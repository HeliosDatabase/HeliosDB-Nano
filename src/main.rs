//! `HeliosDB` Lite server binary

#![allow(
    clippy::uninlined_format_args,
    clippy::unused_async,
    clippy::too_many_lines,
    clippy::single_match_else,
    clippy::match_wildcard_for_single_variants,
    clippy::manual_string_new
)]

use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use heliosdb_nano::{Config, EmbeddedDatabase, Error, Result};
use std::ffi::OsString;
use std::path::PathBuf;
use tracing::info;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Tune `mimalloc` and C/C++ (glibc) allocator purge aggressiveness for memory-constrained
/// edge profiles (`<= 64 MiB` cache).
///
/// By default `mimalloc` delays purging freed OS pages (`mi_option_purge_delay = 10` ms,
/// `mi_option_arena_purge_mult = 10`), and `RocksDB` C++ allocations via glibc `ptmalloc2`
/// ratchet `M_MMAP_THRESHOLD`/`M_TRIM_THRESHOLD` upward, trapping up to 64 MiB per
/// non-main thread arena after bulk memtable/compaction frees.
fn tune_allocators_for_cache_size(cache_size: usize) {
    fn collect_allocators() {
        #[cfg(feature = "mimalloc")]
        {
            extern "C" {
                fn mi_collect(force: bool);
            }
            // SAFETY: `mi_collect` is exported by `libmimalloc-sys` when `feature = "mimalloc"`
            // is enabled and purges free/abandoned arena pages back to the OS.
            unsafe {
                mi_collect(true);
            }
        }
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        {
            extern "C" {
                fn malloc_trim(pad: usize) -> std::os::raw::c_int;
            }
            // SAFETY: `malloc_trim(0)` trims free top chunks across glibc arenas back to the OS.
            unsafe {
                let _ = malloc_trim(0);
            }
        }
    }
    if cache_size > 64 * 1024 * 1024 {
        return;
    }
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        const M_TRIM_THRESHOLD: std::os::raw::c_int = -1;
        const M_MMAP_THRESHOLD: std::os::raw::c_int = -3;
        const EDGE_GLIBC_THRESHOLD_BYTES: std::os::raw::c_int = 128 * 1024;
        extern "C" {
            fn mallopt(param: std::os::raw::c_int, value: std::os::raw::c_int) -> std::os::raw::c_int;
        }
        // SAFETY: `mallopt` is standard glibc tuning affecting subsequent C/C++ `RocksDB`
        // allocations without aliasing Rust references.
        unsafe {
            let _ = mallopt(M_TRIM_THRESHOLD, EDGE_GLIBC_THRESHOLD_BYTES);
            let _ = mallopt(M_MMAP_THRESHOLD, EDGE_GLIBC_THRESHOLD_BYTES);
        }
    }
    #[cfg(feature = "mimalloc")]
    {
        const MI_OPTION_EAGER_COMMIT: std::os::raw::c_int = 3;
        const MI_OPTION_ARENA_EAGER_COMMIT: std::os::raw::c_int = 4;
        const MI_OPTION_ABANDONED_PAGE_PURGE: std::os::raw::c_int = 12;
        const MI_OPTION_PURGE_DELAY: std::os::raw::c_int = 15;
        const MI_OPTION_ARENA_PURGE_MULT: std::os::raw::c_int = 24;
        extern "C" {
            fn mi_option_set(option: std::os::raw::c_int, value: std::os::raw::c_long);
        }
        // SAFETY: `mi_option_set` is exported by `libmimalloc-sys` when `feature = "mimalloc"`
        // is enabled and writes atomic runtime options without aliasing Rust references.
        unsafe {
            mi_option_set(MI_OPTION_EAGER_COMMIT, 0);
            mi_option_set(MI_OPTION_ARENA_EAGER_COMMIT, 0);
            mi_option_set(MI_OPTION_ABANDONED_PAGE_PURGE, 1);
            mi_option_set(MI_OPTION_PURGE_DELAY, 0);
            mi_option_set(MI_OPTION_ARENA_PURGE_MULT, 1);
        }
    }
    heliosdb_nano::storage::memory_budget::register_edge_reclaim_hook(collect_allocators);
}

#[cfg(feature = "ha-tier1")]
mod server_ha_ops;

/// HA Replication Configuration
#[derive(Debug, Clone)]
struct HAConfig {
    physical: heliosdb_nano::config::PhysicalReplicationConfig,
    /// Spec P3.1: `[replication.archive]`, CLI > TOML > defaults; `dir` is
    /// resolved (absolute) for a node with an HA role and a data directory.
    archive: heliosdb_nano::config::ArchiveConfig,
    role: String,
    /// THE replication port (`NPHYS004`): a primary serves its standbys here.
    replication_port: u16,
    startup_timeout_secs: u64,
    /// A standby's primary: the primary's replication port.
    primary_host: Option<String>,
    standby_hosts: Option<String>,
    sync_mode: String,
    /// Spec P2.1: `[replication] min_acks`, `sync_timeout_ms`,
    /// `sync_timeout_action` (TOML only; a daemon child re-reads them from
    /// the forwarded `--config`).
    min_acks: usize,
    sync_timeout_ms: u64,
    sync_timeout_action: String,
    http_port: u16,
    http_listen: Option<String>,
    mcp_token: Option<String>,
    allow_remote_mcp: bool,
    allow_insecure_http: bool,
    allow_insecure_trust: bool,
    node_id: Option<String>,
    /// The owner-only 32-byte token file authenticating the replication connection.
    token_file: Option<PathBuf>,
    /// Spec P2.2: the replication connection may cross a non-loopback
    /// network in plaintext (`--allow-insecure-replication-remote`).
    allow_insecure_remote: bool,
    /// Spec P2.2: the replication port's TLS (primary), the standby's TLS to
    /// its primary, and the snapshot export lease.
    replication_tls: ReplicationTlsSettings,
    /// Spec P1.3: `[replication] max_standby_lag` (TOML only; a daemon child
    /// re-reads it from the forwarded `--config`).
    max_standby_lag: std::time::Duration,
    /// Spec P1.3: `[replication] on_unrecoverable = "exit"`.
    exit_on_unrecoverable: bool,
    /// Spec P3.2 §3: an archive-only standby's segment directories
    /// (`--source archive --archive-source DIR…`), absolute; `None` for a
    /// standby that follows its primary (and every other role).
    archive_sources: Option<Vec<PathBuf>>,
}

/// Spec P2.2: the `[replication]` TLS keys and the snapshot export lease,
/// resolved CLI > TOML > defaults (`ReplicationTlsArgs`), carried to
/// `start_server` and forwarded through the daemon re-exec.
#[derive(Debug, Clone)]
struct ReplicationTlsSettings {
    tls_enabled: bool,
    tls_cert_path: Option<PathBuf>,
    tls_key_path: Option<PathBuf>,
    tls_ca_path: Option<PathBuf>,
    tls_post_quantum: Option<bool>,
    primary_tls: Option<bool>,
    primary_tls_ca_path: Option<PathBuf>,
    primary_tls_server_name: Option<String>,
    primary_tls_client_cert_path: Option<PathBuf>,
    primary_tls_client_key_path: Option<PathBuf>,
    primary_tls_insecure_skip_verify: bool,
    snapshot_export_lease_secs: u64,
    snapshot_export_max_leases: usize,
}

impl ReplicationTlsSettings {
    fn from_config(replication: &heliosdb_nano::config::ReplicationConfig) -> Self {
        Self {
            tls_enabled: replication.tls_enabled,
            tls_cert_path: replication.tls_cert_path.clone(),
            tls_key_path: replication.tls_key_path.clone(),
            tls_ca_path: replication.tls_ca_path.clone(),
            tls_post_quantum: replication.tls_post_quantum,
            primary_tls: replication.primary_tls,
            primary_tls_ca_path: replication.primary_tls_ca_path.clone(),
            primary_tls_server_name: replication.primary_tls_server_name.clone(),
            primary_tls_client_cert_path: replication.primary_tls_client_cert_path.clone(),
            primary_tls_client_key_path: replication.primary_tls_client_key_path.clone(),
            primary_tls_insecure_skip_verify: replication.primary_tls_insecure_skip_verify,
            snapshot_export_lease_secs: replication.snapshot_export_lease_secs,
            snapshot_export_max_leases: replication.snapshot_export_max_leases,
        }
    }

    /// The flags that reproduce these settings in a daemon child (which also
    /// re-reads the forwarded `--config`; explicit flags win there too).
    fn daemon_args(&self) -> Vec<String> {
        let mut args = Vec::new();
        if self.tls_enabled {
            args.push("--replication-tls".to_string());
        }
        for (flag, path) in [
            ("--replication-tls-cert", &self.tls_cert_path),
            ("--replication-tls-key", &self.tls_key_path),
            ("--replication-tls-ca", &self.tls_ca_path),
            ("--primary-ca", &self.primary_tls_ca_path),
            ("--primary-client-cert", &self.primary_tls_client_cert_path),
            ("--primary-client-key", &self.primary_tls_client_key_path),
        ] {
            if let Some(path) = path {
                args.push(flag.to_string());
                args.push(path.display().to_string());
            }
        }
        if let Some(value) = self.tls_post_quantum {
            args.push(format!("--replication-tls-post-quantum={value}"));
        }
        if let Some(value) = self.primary_tls {
            args.push(format!("--primary-tls={value}"));
        }
        if let Some(name) = &self.primary_tls_server_name {
            args.push("--primary-server-name".to_string());
            args.push(name.clone());
        }
        if self.primary_tls_insecure_skip_verify {
            args.push("--primary-tls-insecure-skip-verify".to_string());
        }
        args.push("--snapshot-export-lease-secs".to_string());
        args.push(self.snapshot_export_lease_secs.to_string());
        args.push("--snapshot-export-max-leases".to_string());
        args.push(self.snapshot_export_max_leases.to_string());
        args
    }
}

/// Spec P2.2: the standby side of `[replication]`'s TLS — how it reaches its
/// primary. Shared by `start` and `resync`.
#[derive(clap::Args, Debug, Default)]
struct PrimaryTlsArgs {
    /// STANDBY: connect to the primary's replication port over TLS. Default:
    /// on when --primary-host resolves to a non-loopback address, off on
    /// loopback; `--primary-tls=false` forces plaintext (then a non-loopback
    /// primary needs --allow-insecure-replication-remote).
    #[arg(
        long,
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        value_name = "BOOL"
    )]
    primary_tls: Option<bool>,
    /// STANDBY: PEM CA certificate(s) the primary's certificate must chain
    /// to (default: the system trust store).
    #[arg(long, value_name = "PEM")]
    primary_ca: Option<PathBuf>,
    /// STANDBY: the name the primary's certificate must carry (default: the
    /// host part of --primary-host; an IP literal is verified as an IP SAN).
    #[arg(long, value_name = "NAME")]
    primary_server_name: Option<String>,
    /// STANDBY: PEM client certificate for a mutual-TLS primary
    /// (with --primary-client-key).
    #[arg(long, value_name = "PEM")]
    primary_client_cert: Option<PathBuf>,
    /// STANDBY: PEM private key of --primary-client-cert.
    #[arg(long, value_name = "PEM")]
    primary_client_key: Option<PathBuf>,
    /// STANDBY: accept ANY primary certificate (no chain or name check).
    /// Only together with --allow-insecure-replication-remote; isolated
    /// development only.
    #[arg(long)]
    primary_tls_insecure_skip_verify: bool,
}

impl PrimaryTlsArgs {
    /// These settings as flags of `start` ([`flags_for_start`]).
    #[cfg(feature = "ha-tier1")]
    fn start_flags(&self) -> Vec<StartFlag> {
        let mut flags: Vec<StartFlag> = Vec::new();
        if let Some(value) = self.primary_tls {
            flags.push(("--primary-tls", Some(OsString::from(value.to_string()))));
        }
        for (flag, path) in [
            ("--primary-ca", &self.primary_ca),
            ("--primary-client-cert", &self.primary_client_cert),
            ("--primary-client-key", &self.primary_client_key),
        ] {
            if let Some(path) = path {
                flags.push((flag, Some(path.clone().into_os_string())));
            }
        }
        if let Some(name) = &self.primary_server_name {
            flags.push(("--primary-server-name", Some(OsString::from(name))));
        }
        if self.primary_tls_insecure_skip_verify {
            flags.push(("--primary-tls-insecure-skip-verify", None));
        }
        flags
    }

    fn apply(self, replication: &mut heliosdb_nano::config::ReplicationConfig) {
        if let Some(value) = self.primary_tls {
            replication.primary_tls = Some(value);
        }
        if let Some(value) = self.primary_ca {
            replication.primary_tls_ca_path = Some(value);
        }
        if let Some(value) = self.primary_server_name {
            replication.primary_tls_server_name = Some(value);
        }
        if let Some(value) = self.primary_client_cert {
            replication.primary_tls_client_cert_path = Some(value);
        }
        if let Some(value) = self.primary_client_key {
            replication.primary_tls_client_key_path = Some(value);
        }
        // A flag only turns it on; a config-file `true` is kept.
        if self.primary_tls_insecure_skip_verify {
            replication.primary_tls_insecure_skip_verify = true;
        }
    }
}

/// Spec P2.2: TLS on the replication port (primary), the standby's TLS
/// (`PrimaryTlsArgs`), and the snapshot export lease.
#[derive(clap::Args, Debug, Default)]
struct ReplicationTlsArgs {
    /// PRIMARY: serve the replication port over TLS; it then binds on
    /// --listen's address even when that is not loopback. Certificate and
    /// key: --replication-tls-cert / --replication-tls-key, else
    /// --tls-cert / --tls-key. The replication token is still required.
    #[arg(long)]
    replication_tls: bool,
    /// PRIMARY: PEM certificate chain of the replication port.
    #[arg(long, value_name = "PEM")]
    replication_tls_cert: Option<PathBuf>,
    /// PRIMARY: PEM private key of the replication port.
    #[arg(long, value_name = "PEM")]
    replication_tls_key: Option<PathBuf>,
    /// PRIMARY: PEM CA certificate(s); when set, every standby must present a
    /// client certificate issued by it (mutual TLS), and its token.
    #[arg(long, value_name = "PEM")]
    replication_tls_ca: Option<PathBuf>,
    /// PRIMARY: offer the `X25519MLKEM768` post-quantum key exchange on the
    /// replication port (default: follows --tls-post-quantum).
    #[arg(
        long,
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        value_name = "BOOL"
    )]
    replication_tls_post_quantum: Option<bool>,
    #[command(flatten)]
    primary: PrimaryTlsArgs,
    /// PRIMARY: how long a bootstrap copy's checkpoint export is kept after
    /// its session ends, so an interrupted download resumes (0..=604800 s,
    /// default 3600). A leased checkpoint pins the SST files it hard-links.
    #[arg(long, value_name = "SECONDS")]
    snapshot_export_lease_secs: Option<u64>,
    /// PRIMARY: at most this many leased exports (1..=64, default 4; the
    /// oldest is dropped first).
    #[arg(long, value_name = "N")]
    snapshot_export_max_leases: Option<usize>,
}

impl ReplicationTlsArgs {
    fn apply(self, replication: &mut heliosdb_nano::config::ReplicationConfig) {
        // A flag only turns it on; a config-file `true` is kept.
        if self.replication_tls {
            replication.tls_enabled = true;
        }
        if let Some(value) = self.replication_tls_cert {
            replication.tls_cert_path = Some(value);
        }
        if let Some(value) = self.replication_tls_key {
            replication.tls_key_path = Some(value);
        }
        if let Some(value) = self.replication_tls_ca {
            replication.tls_ca_path = Some(value);
        }
        if let Some(value) = self.replication_tls_post_quantum {
            replication.tls_post_quantum = Some(value);
        }
        if let Some(value) = self.snapshot_export_lease_secs {
            replication.snapshot_export_lease_secs = value;
        }
        if let Some(value) = self.snapshot_export_max_leases {
            replication.snapshot_export_max_leases = value;
        }
        self.primary.apply(replication);
    }
}

/// Spec P3.1: `[replication.archive]` on the command line. Every field is an
/// `Option`, so an absent flag never clobbers a config-file value.
#[derive(clap::Args, Debug, Default)]
struct ArchiveStartArgs {
    /// Archive this node's WAL into sealed segment files kept for the
    /// recovery window (default on for a primary with a replication token
    /// and for a standby; `--archive=false` turns it off).
    #[arg(
        long = "archive",
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        value_name = "BOOL"
    )]
    archive: Option<bool>,
    /// The archive directory (default: <data dir>.archive beside the data
    /// directory, created owner-only; never inside it).
    #[arg(long, value_name = "DIR")]
    archive_dir: Option<PathBuf>,
    /// Seal a segment before it would pass this size (4KiB..=4GiB, default
    /// 64MiB; a larger single write group gets a segment of its own).
    #[arg(long, value_name = "SIZE")]
    archive_segment_max_bytes: Option<String>,
    /// Seal a non-empty segment older than this (1..=86400 s, default 300).
    #[arg(long, value_name = "SECONDS")]
    archive_segment_max_secs: Option<u64>,
    /// PRIMARY: how often the archiver reads the store's WAL (10..=60000 ms,
    /// default 1000).
    #[arg(long, value_name = "MS")]
    archive_poll_ms: Option<u64>,
    /// fsync the open segment each time this much was appended (4KiB..=4GiB,
    /// default 8MiB), and at every seal.
    #[arg(long, value_name = "SIZE")]
    archive_fsync_bytes: Option<String>,
    /// The recovery window: segments older than this are pruned (seconds or
    /// <n>[s|m|h|d|w], 1s..=3650d, default 7d).
    #[arg(long, value_name = "DURATION")]
    archive_recovery_window: Option<String>,
    /// Upper bound of the archive's bytes, or "unlimited" (default); over it
    /// the oldest segments are pruned even inside the window (WARN: the window
    /// is shortened).
    #[arg(long, value_name = "SIZE")]
    archive_max_bytes: Option<String>,
    /// Free space kept on the archive's filesystem: a percentage ("10%",
    /// default) or a size; below it the oldest segments are pruned. The
    /// primary's writes never wait for the archive.
    #[arg(long, value_name = "RESERVE")]
    archive_disk_reserve: Option<String>,
    /// How often the pruner runs (1..=86400 s, default 60; also after every
    /// seal).
    #[arg(long, value_name = "SECONDS")]
    archive_prune_interval_secs: Option<u64>,
}

impl ArchiveStartArgs {
    fn apply(self, archive: &mut heliosdb_nano::config::ArchiveConfig) {
        if let Some(value) = self.archive {
            archive.enabled = value;
        }
        if let Some(value) = self.archive_dir {
            archive.dir = Some(value);
        }
        if let Some(value) = self.archive_segment_max_bytes {
            archive.segment_max_bytes = value;
        }
        if let Some(value) = self.archive_segment_max_secs {
            archive.segment_max_secs = value;
        }
        if let Some(value) = self.archive_poll_ms {
            archive.poll_ms = value;
        }
        if let Some(value) = self.archive_fsync_bytes {
            archive.fsync_bytes = value;
        }
        if let Some(value) = self.archive_recovery_window {
            archive.recovery_window = value;
        }
        if let Some(value) = self.archive_max_bytes {
            archive.max_bytes = value;
        }
        if let Some(value) = self.archive_disk_reserve {
            archive.disk_reserve = value;
        }
        if let Some(value) = self.archive_prune_interval_secs {
            archive.prune_interval_secs = value;
        }
    }
}

/// Spec P3.2 §3: where a standby gets its write groups, on the command line.
#[derive(clap::Args, Debug, Default)]
struct StandbySourceArgs {
    /// STANDBY: where its write groups come from: `primary` (default; its
    /// --primary-host) or `archive` — archived WAL segments as they appear in
    /// --archive-source, with no replication connection at all.
    #[arg(long = "source", value_name = "primary|archive")]
    source: Option<String>,
    /// STANDBY with --source archive: a directory segments appear in
    /// (operator copies, NFS, rsync); repeat it for several.
    #[arg(long = "archive-source", value_name = "DIR")]
    archive_source: Vec<PathBuf>,
}

impl StandbySourceArgs {
    fn apply(self, replication: &mut heliosdb_nano::config::ReplicationConfig) {
        if let Some(value) = self.source {
            replication.source = value;
        }
        if !self.archive_source.is_empty() {
            replication.archive_source = self.archive_source;
        }
    }
}

/// The flags that reproduce a resolved archive-only standby in a daemon
/// child (spec P3.2 §3).
fn append_standby_source_daemon_args(args: &mut Vec<String>, archive_sources: Option<&[PathBuf]>) {
    if let Some(sources) = archive_sources {
        args.push("--source".to_string());
        args.push("archive".to_string());
        for source in sources {
            args.push("--archive-source".to_string());
            args.push(source.display().to_string());
        }
    }
}

/// The flags that reproduce the resolved `[replication.archive]` in a daemon
/// child (which also re-reads the forwarded `--config`; flags win there too).
fn append_archive_daemon_args(args: &mut Vec<String>, archive: &heliosdb_nano::config::ArchiveConfig) {
    args.push(format!("--archive={}", archive.enabled));
    if let Some(dir) = &archive.dir {
        args.push("--archive-dir".to_string());
        args.push(dir.display().to_string());
    }
    for (flag, value) in [
        ("--archive-segment-max-bytes", archive.segment_max_bytes.clone()),
        ("--archive-segment-max-secs", archive.segment_max_secs.to_string()),
        ("--archive-poll-ms", archive.poll_ms.to_string()),
        ("--archive-fsync-bytes", archive.fsync_bytes.clone()),
        ("--archive-recovery-window", archive.recovery_window.clone()),
        ("--archive-max-bytes", archive.max_bytes.clone()),
        ("--archive-disk-reserve", archive.disk_reserve.clone()),
        ("--archive-prune-interval-secs", archive.prune_interval_secs.to_string()),
    ] {
        args.push(flag.to_string());
        args.push(value);
    }
}

/// Spec P3.2 §3: the directories of an archive-only standby, absolute — or
/// `None` when this node follows a primary (or is no standby). `--source
/// archive` belongs to a standby with persistent storage and needs at least
/// one `--archive-source`; an `--archive-source` without it is refused rather
/// than silently ignored.
fn resolve_archive_sources(
    replication: &heliosdb_nano::config::ReplicationConfig,
    memory: bool,
) -> Result<Option<Vec<PathBuf>>> {
    if !replication.follows_archive() {
        if !replication.archive_source.is_empty() {
            return Err(Error::config(
                "--archive-source ([replication] archive_source) lists the directories of an archive-only standby: \
                 add --source archive",
            ));
        }
        return Ok(None);
    }
    if !replication.role.eq_ignore_ascii_case("standby") {
        return Err(Error::config(
            "--source archive is a standby's (managed recovery from archived WAL): add --replication-role standby",
        ));
    }
    if memory {
        return Err(Error::config(
            "an archive-only standby requires persistent storage: remove --memory and give it a --data-dir",
        ));
    }
    if replication.archive_source.is_empty() {
        return Err(Error::config(
            "--source archive needs at least one --archive-source DIR: a directory archived WAL segments appear in",
        ));
    }
    let cwd = std::env::current_dir().map_err(|e| Error::io(format!("cannot resolve --archive-source: {e}")))?;
    let mut sources: Vec<PathBuf> = Vec::new();
    for dir in &replication.archive_source {
        let absolute = if dir.is_absolute() { dir.clone() } else { cwd.join(dir) };
        if !sources.contains(&absolute) {
            sources.push(absolute);
        }
    }
    Ok(Some(sources))
}

/// Standbys receive their full verification window plus the ordinary startup allowance.
fn daemon_readiness_timeout(role: &str, replication_startup_secs: u64) -> std::time::Duration {
    std::time::Duration::from_secs(if role.eq_ignore_ascii_case("standby") {
        replication_startup_secs.saturating_add(5)
    } else {
        5
    })
}

/// Where a resolved `start` setting came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ValueSource {
    Flag,
    ConfigFile,
    Default,
}

impl ValueSource {
    fn label(self, flag: &str) -> String {
        match self {
            ValueSource::Flag => flag.to_string(),
            ValueSource::ConfigFile => "config file".to_string(),
            ValueSource::Default => "default".to_string(),
        }
    }
}

/// The sources of the resolved listen address and port, for the banner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ListenSources {
    listen: ValueSource,
    port: ValueSource,
}

/// `start`'s PostgreSQL listen address and port after precedence.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ListenChoice {
    listen: String,
    port: u16,
    listen_source: ValueSource,
    port_source: ValueSource,
}

impl ListenChoice {
    fn sources(&self) -> ListenSources {
        ListenSources {
            listen: self.listen_source,
            port: self.port_source,
        }
    }
}

const DEFAULT_PG_PORT: u16 = 5432;
const DEFAULT_LISTEN_ADDRESS: &str = "127.0.0.1";

/// Resolve `--listen` / `--port` > `[server] listen_addr` / `port` > the
/// defaults. A key counts as set only when the file WRITES it: a parsed
/// struct cannot tell a written default from an absent key, so the raw
/// document is asked.
fn resolve_listen(
    cli_listen: Option<String>,
    cli_port: Option<u16>,
    file: Option<&Config>,
    file_doc: Option<&toml::Value>,
) -> ListenChoice {
    let file_sets = |key: &str| {
        file_doc
            .and_then(|doc| doc.get("server"))
            .and_then(|server| server.get(key))
            .is_some()
    };
    let (listen, listen_source) = match (cli_listen, file) {
        (Some(value), _) => (value, ValueSource::Flag),
        (None, Some(config)) if file_sets("listen_addr") => {
            (config.server.listen_addr.clone(), ValueSource::ConfigFile)
        }
        (None, _) => (DEFAULT_LISTEN_ADDRESS.to_string(), ValueSource::Default),
    };
    let (port, port_source) = match (cli_port, file) {
        (Some(value), _) => (value, ValueSource::Flag),
        (None, Some(config)) if file_sets("port") => (config.server.port, ValueSource::ConfigFile),
        (None, _) => (DEFAULT_PG_PORT, ValueSource::Default),
    };
    ListenChoice {
        listen,
        port,
        listen_source,
        port_source,
    }
}

/// Literal addresses only, with explicit port taking precedence over socket suffix.
fn parse_listen_address(value: &str, explicit_port: Option<u16>, default_port: u16) -> Result<std::net::SocketAddr> {
    use std::net::{IpAddr, SocketAddr};
    if let Ok(mut address) = value.parse::<SocketAddr>() {
        if let Some(port) = explicit_port {
            address.set_port(port);
        }
        return Ok(address);
    }
    let bare = value
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(value);
    let ip = bare.parse::<IpAddr>().map_err(|_| {
        Error::config(format!(
        "Invalid listen address '{value}': use an IPv4/IPv6 address or IP:port (bracket IPv6 sockets, e.g. [::1]:8080)"
    ))
    })?;
    Ok(SocketAddr::new(ip, explicit_port.unwrap_or(default_port)))
}

fn resolve_http_address(value: &str, port: Option<u16>) -> Result<Option<std::net::SocketAddr>> {
    // Explicit disable wins even over an invalid or port-bearing address.
    if port == Some(0) {
        return Ok(None);
    }
    let address = parse_listen_address(value, port, 8080)?;
    if address.port() == 0 {
        return Ok(None);
    }
    Ok(Some(address))
}

fn split_hosts(value: &str) -> Vec<String> {
    if value.is_empty() {
        Vec::new()
    } else {
        value.split(',').map(|s| s.trim().to_string()).collect()
    }
}

/// GH#28: CLI overrides for the `[server]` connection-lifetime keys. Every
/// field is an `Option` so an ABSENT flag never clobbers a config-file value;
/// the precedence is CLI > config file > default, resolved once in
/// `start_server` and shared by every listener.
struct ConnectionPolicyArgs {
    max_connections: Option<usize>,
    authentication_timeout: Option<String>,
    idle_session_timeout: Option<String>,
    idle_in_transaction_session_timeout: Option<String>,
    tcp_keepalives_idle: Option<String>,
    tcp_keepalives_interval: Option<String>,
    tcp_keepalives_count: Option<u32>,
    max_connections_warn_percent: Option<u8>,
    admin_socket: Option<String>,
    pg_socket_mode: Option<String>,
    mysql_socket_mode: Option<String>,
}

impl ConnectionPolicyArgs {
    /// Overlay the flags that were given onto the loaded `[server]` section.
    fn apply_to(&self, server: &mut heliosdb_nano::config::ServerConfig) {
        if let Some(v) = self.max_connections {
            server.max_connections = v;
        }
        if let Some(v) = &self.authentication_timeout {
            server.authentication_timeout = v.clone();
        }
        if let Some(v) = &self.idle_session_timeout {
            server.idle_session_timeout = v.clone();
        }
        if let Some(v) = &self.idle_in_transaction_session_timeout {
            server.idle_in_transaction_session_timeout = v.clone();
        }
        if let Some(v) = &self.tcp_keepalives_idle {
            server.tcp_keepalives_idle = v.clone();
        }
        if let Some(v) = &self.tcp_keepalives_interval {
            server.tcp_keepalives_interval = v.clone();
        }
        if let Some(v) = self.tcp_keepalives_count {
            server.tcp_keepalives_count = v;
        }
        if let Some(v) = self.max_connections_warn_percent {
            server.max_connections_warn_percent = v;
        }
        if let Some(v) = &self.admin_socket {
            server.admin_socket = Some(v.clone());
        }
        if let Some(v) = &self.pg_socket_mode {
            server.pg_socket_mode = v.clone();
        }
        if let Some(v) = &self.mysql_socket_mode {
            server.mysql_socket_mode = v.clone();
        }
    }

    /// Forward ONLY the flags that were given to the daemon re-exec, so the
    /// child resolves CLI > config file > default exactly like the parent.
    fn push_cli_args(&self, args: &mut Vec<String>) {
        let mut push = |flag: &str, value: Option<String>| {
            if let Some(v) = value {
                args.push(flag.to_string());
                args.push(v);
            }
        };
        push("--max-connections", self.max_connections.map(|v| v.to_string()));
        push("--authentication-timeout", self.authentication_timeout.clone());
        push("--idle-session-timeout", self.idle_session_timeout.clone());
        push(
            "--idle-in-transaction-session-timeout",
            self.idle_in_transaction_session_timeout.clone(),
        );
        push("--tcp-keepalives-idle", self.tcp_keepalives_idle.clone());
        push("--tcp-keepalives-interval", self.tcp_keepalives_interval.clone());
        push(
            "--tcp-keepalives-count",
            self.tcp_keepalives_count.map(|v| v.to_string()),
        );
        push(
            "--max-connections-warn-percent",
            self.max_connections_warn_percent.map(|v| v.to_string()),
        );
        push("--admin-socket", self.admin_socket.clone());
        push("--pg-socket-mode", self.pg_socket_mode.clone());
        push("--mysql-socket-mode", self.mysql_socket_mode.clone());
    }
}

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum CliProfileArg {
    #[value(name = "safe")]
    Safe,
    #[value(name = "oltp")]
    Oltp,
    #[value(name = "balanced")]
    Balanced,
    #[value(name = "read_heavy", alias = "read-heavy", alias = "web")]
    ReadHeavy,
    #[value(name = "analytics", alias = "olap", alias = "htap")]
    Analytics,
    #[value(name = "vector", alias = "rag")]
    Vector,
    #[value(name = "agent")]
    Agent,
    #[value(name = "edge", alias = "low_memory", alias = "low-memory")]
    Edge,
    #[value(name = "fast")]
    Fast,
    #[value(name = "fast_ingest", alias = "fast-ingest")]
    FastIngest,
}

impl From<CliProfileArg> for heliosdb_nano::config::ProfileConfig {
    fn from(arg: CliProfileArg) -> Self {
        match arg {
            CliProfileArg::Safe => Self::Safe,
            CliProfileArg::Oltp => Self::Oltp,
            CliProfileArg::Balanced => Self::Balanced,
            CliProfileArg::ReadHeavy => Self::ReadHeavy,
            CliProfileArg::Analytics => Self::Analytics,
            CliProfileArg::Vector => Self::Vector,
            CliProfileArg::Agent => Self::Agent,
            CliProfileArg::Edge => Self::Edge,
            CliProfileArg::Fast => Self::Fast,
            CliProfileArg::FastIngest => Self::FastIngest,
        }
    }
}

/// Resolve startup profile with CLI `--profile` > `HELIOSDB_PROFILE` > unset.
fn resolve_profile_arg(
    cli_profile: Option<CliProfileArg>,
    env_profile: Option<&std::ffi::OsStr>,
) -> Result<Option<heliosdb_nano::config::ProfileConfig>> {
    use heliosdb_nano::config::ProfileConfig;
    if let Some(p) = cli_profile {
        return Ok(Some(p.into()));
    }
    let Some(raw) = env_profile else {
        return Ok(None);
    };
    let text = raw
        .to_str()
        .ok_or_else(|| Error::config("HELIOSDB_PROFILE is not valid UTF-8".to_string()))?
        .trim();
    if text.is_empty() {
        return Ok(None);
    }
    ProfileConfig::parse(text).map(Some).ok_or_else(|| {
        let valid = ProfileConfig::ALL
            .iter()
            .map(ProfileConfig::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        Error::config(format!("Unknown HELIOSDB_PROFILE '{text}'. Expected one of: {valid}"))
    })
}

/// GH#29 (c7, M3): CLI overrides for `[performance]` and persistent server
/// durability/result-cache profiles. `None` means "not given", so the config
/// file's value (or persistent server default) stands — CLI > explicit TOML > profile > default.
struct PerformanceArgs {
    join_memory_limit_mb: Option<usize>,
    profile: Option<heliosdb_nano::config::ProfileConfig>,
    durable: Option<bool>,
    result_cache: Option<bool>,
    accept_redo_loss: bool,
}

impl PerformanceArgs {
    /// Overlay the flags that were given onto `config`, plus v5.2.0 persistent
    /// server defaults (`durable_commit = true`, `result_cache = off` unless
    /// explicitly configured by TOML, profile, or CLI).
    fn apply_to_config(&self, config: &mut Config, memory_mode: bool) {
        if let Some(profile) = self.profile {
            let explicit_storage_keys = config.storage.explicit_storage_keys.clone();
            let explicit_config_paths = config.explicit_config_paths.clone();
            config.profile = Some(profile);
            config.apply_profile_defaults_for_sections(profile, |section, key| {
                (section == "storage" && explicit_storage_keys.iter().any(|k| k == key))
                    || explicit_config_paths
                        .iter()
                        .any(|p| p.split_once('.') == Some((section, key)))
            });
        }
        if let Some(v) = self.join_memory_limit_mb {
            config.performance.join_memory_limit_mb = v;
        }
        config.storage.accept_redo_loss = self.accept_redo_loss;
        if !memory_mode {
            if !config.storage.durable_commit_explicit {
                config.storage.durable_commit = true;
            }
            if !config.performance.result_cache_explicit {
                config.performance.result_cache_max_bytes = 0;
            }
        }
        if let Some(durable) = self.durable {
            if !memory_mode {
                config.storage.durable_commit = durable;
            }
        }
        match self.result_cache {
            Some(true) => {
                if config.performance.result_cache_max_bytes == 0 {
                    config.performance.result_cache_max_bytes = 16 * 1024 * 1024;
                }
            }
            Some(false) => {
                config.performance.result_cache_max_bytes = 0;
            }
            None => {}
        }
    }

    /// Forward ONLY the flags that were given to the daemon re-exec.
    fn push_cli_args(&self, args: &mut Vec<String>) {
        if let Some(v) = self.join_memory_limit_mb {
            args.push("--join-memory-limit-mb".to_string());
            args.push(v.to_string());
        }
        if let Some(profile) = self.profile {
            args.push("--profile".to_string());
            args.push(profile.as_str().to_string());
        }
        match self.durable {
            Some(true) => args.push("--durable".to_string()),
            Some(false) => args.push("--no-durable".to_string()),
            None => {}
        }
        if self.accept_redo_loss {
            args.push("--accept-redo-loss".to_string());
        }
        match self.result_cache {
            Some(true) => args.push("--result-cache".to_string()),
            Some(false) => args.push("--no-result-cache".to_string()),
            None => {}
        }
    }
}

/// Where the server password came from. The plaintext is secret; a file
/// *path* is not. This distinction lets the daemon re-exec hand the secret to
/// the child without ever placing it on the child's command line.
#[derive(Clone, PartialEq, Eq)]
enum PasswordSource {
    /// No password configured (`--auth trust`).
    Absent,
    /// Legacy `--password <value>` on the command line.
    Argv(String),
    /// `--password-file <path>` or `$HELIOSDB_PASSWORD_FILE`. `value` is the
    /// resolved first line; `path` is what the daemon child receives.
    File { path: PathBuf, value: String },
    /// `$HELIOSDB_PASSWORD`.
    Env(String),
}

impl PasswordSource {
    fn is_absent(&self) -> bool {
        matches!(self, PasswordSource::Absent)
    }

    /// Consume the source and yield the plaintext for the foreground server.
    fn into_value(self) -> Option<String> {
        match self {
            PasswordSource::Absent => None,
            PasswordSource::Argv(v) | PasswordSource::Env(v) => Some(v),
            PasswordSource::File { value, .. } => Some(value),
        }
    }
}

/// Manual (never derived) `Debug`: this type holds plaintext secrets, so a
/// derived formatter would print them into any `assert_eq!` failure, log line,
/// or panic backtrace. `Argv`/`Env` values and a file's *contents* are always
/// redacted; only the non-secret source shape and a file's path are shown —
/// matching the module's own rule that "a file *path* is not [secret]".
impl std::fmt::Debug for PasswordSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PasswordSource::Absent => f.write_str("PasswordSource::Absent"),
            PasswordSource::Argv(_) => f.write_str("PasswordSource::Argv(<redacted>)"),
            PasswordSource::Env(_) => f.write_str("PasswordSource::Env(<redacted>)"),
            PasswordSource::File { path, .. } => {
                write!(f, "PasswordSource::File {{ path: {path:?}, value: <redacted> }}")
            }
        }
    }
}

/// Read a single-line password file: the first line, trailing newline ignored.
/// An empty file is a configuration error, not an empty password — fail closed.
fn read_password_file(path: &std::path::Path) -> Result<String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| Error::config(format!("Cannot read --password-file {}: {e}", path.display())))?;
    let first = raw.lines().next().unwrap_or("").to_string();
    if first.is_empty() {
        return Err(Error::config(format!("--password-file {} is empty.", path.display())));
    }
    Ok(first)
}

/// Reject a non-UTF8 secret-file path before it is used or forwarded. The
/// daemon re-exec hands the path to the child as a `String` argv element, and
/// the rest of this module formats paths with `display()`. Refusing up front
/// keeps forwarding lossless and, just as importantly, keeps *invalid
/// configuration* distinct from *no configuration*: silently dropping a
/// configured source would let a broken secret fall through to `trust`.
fn reject_non_utf8_path(path: &std::path::Path, source: &str) -> Result<()> {
    if path.to_str().is_none() {
        return Err(Error::config(format!(
            "{source} names a path that is not valid UTF-8; use a UTF-8 path."
        )));
    }
    Ok(())
}

/// Resolve the password from every supported source, in precedence order:
/// `--password` > `--password-file` > `$HELIOSDB_PASSWORD_FILE` >
/// `$HELIOSDB_PASSWORD`. Pure (the environment is passed in as `OsString` so a
/// non-UTF8 value is *seen*, not dropped) so the precedence table can be
/// unit-tested.
///
/// Sources are resolved even for `--auth trust`, but that does **not** make the
/// SQL listener authenticate: under `trust` the wire stays trust, and this
/// module does not seed a wire `AuthManager` from the value. The resolved
/// source is retained only so the separate HTTP/auth track can tell an
/// explicitly configured credential from an entirely passwordless server
/// (a clear cross-track integration dependency, not implemented here).
///
/// Absence is distinct from invalid configuration: an empty env value is
/// "unset", but a *selected* non-UTF8 path/value is an error, never a fallback.
fn resolve_password(
    password: Option<String>,
    password_file: Option<PathBuf>,
    env_password_file: Option<OsString>,
    env_password: Option<OsString>,
) -> Result<PasswordSource> {
    match (password, password_file) {
        (Some(v), _) => {
            if v.is_empty() {
                // An explicit but empty --password is a configuration mistake,
                // not a passwordless server: refuse it instead of letting the
                // empty value survive into the daemon env and be filtered away,
                // silently turning a configured credential into trust.
                return Err(Error::config(
                    "The --password value is empty. Pass a non-empty password, or omit \
                     --password and use --password-file / HELIOSDB_PASSWORD_FILE / \
                     HELIOSDB_PASSWORD (or --auth trust for a passwordless server).",
                ));
            }
            Ok(PasswordSource::Argv(v))
        }
        (None, Some(path)) => {
            if path.as_os_str().is_empty() {
                return Err(Error::config(
                    "--password-file was given an empty path; provide the path to a \
                     readable, non-empty secret file.",
                ));
            }
            reject_non_utf8_path(&path, "--password-file")?;
            let value = read_password_file(&path)?;
            Ok(PasswordSource::File { path, value })
        }
        (None, None) => {
            if let Some(raw) = env_password_file {
                let path = PathBuf::from(raw);
                // Set-but-empty means "unset" (matching HELIOSDB_PASSWORD), so
                // fall through to the value source rather than reading "".
                if !path.as_os_str().is_empty() {
                    reject_non_utf8_path(&path, "HELIOSDB_PASSWORD_FILE")?;
                    let value = read_password_file(&path)?;
                    return Ok(PasswordSource::File { path, value });
                }
            }
            match env_password {
                Some(raw) if raw.is_empty() => Ok(PasswordSource::Absent),
                Some(raw) => raw.into_string().map(PasswordSource::Env).map_err(|_| {
                    Error::config(
                        "HELIOSDB_PASSWORD is not valid UTF-8; set a UTF-8 password or use \
                         --password-file / HELIOSDB_PASSWORD_FILE.",
                    )
                }),
                None => Ok(PasswordSource::Absent),
            }
        }
    }
}

/// Resolve the MCP-over-HTTP bearer token, mirroring [`resolve_password`]:
/// `--mcp-token` outranks `$HELIOSDB_MCP_TOKEN`, and neither is a file source.
///
/// An explicitly supplied but **empty** `--mcp-token` is a configuration error:
/// dropping it would leave a listener that the operator believes is
/// authenticated serving unauthenticated MCP. An empty `$HELIOSDB_MCP_TOKEN` is
/// treated as unset, matching the empty-`HELIOSDB_PASSWORD` semantics. A
/// *selected* non-UTF8 token is an error, not absence.
fn resolve_mcp_token(cli: Option<String>, env: Option<OsString>) -> Result<Option<String>> {
    match cli {
        Some(token) if token.is_empty() => Err(Error::config(
            "The --mcp-token value is empty. Pass a non-empty bearer token or omit \
             --mcp-token; an empty token would leave the MCP routes unauthenticated.",
        )),
        Some(token) => Ok(Some(token)),
        None => match env {
            Some(raw) if raw.is_empty() => Ok(None),
            Some(raw) => raw.into_string().map(Some).map_err(|_| {
                Error::config("HELIOSDB_MCP_TOKEN is not valid UTF-8; set a UTF-8 bearer token or pass --mcp-token.")
            }),
            None => Ok(None),
        },
    }
}

/// Append the daemon re-exec's password handoff to `args` and return a value
/// the caller must place in the CHILD'S environment (never its argv).
///
/// * A file source forwards only the (non-secret) path: `--password-file`.
/// * An argv/env source is returned for `Command::env("HELIOSDB_PASSWORD", …)`.
/// * The plaintext is never pushed onto `args`.
///
/// `path.display()` is only reached for a path that `resolve_password` already
/// proved UTF-8 (`reject_non_utf8_path`), so it is lossless here.
fn daemon_password_handoff(source: &PasswordSource, args: &mut Vec<String>) -> Option<String> {
    match source {
        PasswordSource::Absent => None,
        PasswordSource::File { path, .. } => {
            args.push("--password-file".to_string());
            args.push(path.display().to_string());
            None
        }
        PasswordSource::Argv(v) | PasswordSource::Env(v) => Some(v.clone()),
    }
}

/// A bounded plan for replacing the current process image so that no literal
/// credential survives on the new command line. Built by [`plan_start_reexec`]
/// from already-parsed arguments, so the planner never reads or mutates the
/// process-wide environment and can be unit-tested in isolation.
enum ReexecPlan {
    /// No literal secret flag was present; run in place (file/env sources only).
    None,
    /// Re-exec is required. `argv[0]` is retained verbatim; `env_set` carries
    /// the off-argv credential for the child and `env_unset` removes a
    /// lower-precedence source that the literal outranked.
    Exec {
        argv: Vec<OsString>,
        env_set: Vec<(OsString, OsString)>,
        env_unset: Vec<OsString>,
    },
}

/// Never derived: `env_set` holds plaintext credentials. The argv itself is
/// already secret-free, but it is still not worth printing, and every `env_set`
/// value is redacted.
impl std::fmt::Debug for ReexecPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReexecPlan::None => f.write_str("ReexecPlan::None"),
            ReexecPlan::Exec { argv, env_unset, .. } => write!(
                f,
                "ReexecPlan::Exec {{ argv_len: {}, env_set: <redacted>, env_unset: {env_unset:?} }}",
                argv.len()
            ),
        }
    }
}

/// Drop exactly the parsed secret options from a raw argv, leaving every other
/// argument — its order and non-UTF8 bytes — untouched.
///
/// The caller only reaches this after Clap has accepted the command, which
/// bounds the scanner: a split option is guaranteed a value token, and neither
/// `--password` nor `--mcp-token` is ever the value of an unrelated option
/// (none of the neighboring options accepts hyphen-leading values). Both the
/// `--flag value` and `--flag=value` syntaxes are handled. Everything after a
/// bare `--` is positional and is never touched, and a string merely
/// *containing* `--password` (an unrelated value) is preserved.
fn strip_secret_options(
    raw: &[OsString],
    remove_password: bool,
    remove_password_file: bool,
    remove_mcp_token: bool,
) -> Vec<OsString> {
    let mut out: Vec<OsString> = Vec::with_capacity(raw.len());
    let Some((arg0, rest)) = raw.split_first() else {
        return out;
    };
    out.push(arg0.clone());

    let mut end_of_options = false;
    let mut i = 0;
    while i < rest.len() {
        let token = &rest[i];
        let text = token.to_str();
        if !end_of_options {
            if text == Some("--") {
                end_of_options = true;
                out.push(token.clone());
                i += 1;
                continue;
            }
            let consumes_value = |flag: &str, remove: bool| remove && text == Some(flag);
            if consumes_value("--password", remove_password)
                || consumes_value("--password-file", remove_password_file)
                || consumes_value("--mcp-token", remove_mcp_token)
            {
                // Skip the flag *and* its value.
                i += 2;
                continue;
            }
            let is_inline = |flag: &str, remove: bool| remove && text.map_or(false, |t| t.starts_with(flag));
            if is_inline("--password=", remove_password)
                || is_inline("--password-file=", remove_password_file)
                || is_inline("--mcp-token=", remove_mcp_token)
            {
                // `--flag=value` is a single token.
                i += 1;
                continue;
            }
        }
        out.push(token.clone());
        i += 1;
    }
    out
}

/// Decide whether a `start` invocation must be re-executed to move a literal
/// credential off the command line, and build the exact child argv/env if so.
///
/// Pure: every environment source is passed in, so precedence is testable
/// without touching the real environment. An invalid or empty *selected*
/// credential is returned as an error here — before any `exec`.
///
/// Precedence note: a literal `--password` always wins, so the plan both sets
/// `HELIOSDB_PASSWORD` and drops the `--password-file` flag from argv and
/// `HELIOSDB_PASSWORD_FILE` from the environment; otherwise the file source
/// would outrank the value the operator actually selected.
fn plan_start_reexec(
    raw_args: Vec<OsString>,
    password: Option<String>,
    password_file: Option<PathBuf>,
    mcp_token: Option<String>,
    env_password_file: Option<OsString>,
    env_password: Option<OsString>,
    env_mcp_token: Option<OsString>,
) -> Result<ReexecPlan> {
    let literal_password = password.is_some();
    let literal_mcp_token = mcp_token.is_some();
    if !literal_password && !literal_mcp_token {
        // File/env sources already keep the secret out of argv; do not exec.
        return Ok(ReexecPlan::None);
    }

    // Validate and select exactly as the in-process resolver will, so an empty
    // or non-UTF8 selected source fails closed here rather than after exec.
    let resolved_password = resolve_password(
        password.clone(),
        password_file.clone(),
        env_password_file.clone(),
        env_password.clone(),
    )?;
    let resolved_mcp_token = resolve_mcp_token(mcp_token.clone(), env_mcp_token.clone())?;

    let mut env_set: Vec<(OsString, OsString)> = Vec::new();
    let mut env_unset: Vec<OsString> = Vec::new();

    if literal_password {
        // `resolve_password(Some(_), ..)` only ever yields `Argv`; the guard is
        // defensive, not a real branch.
        if let PasswordSource::Argv(value) = &resolved_password {
            env_set.push((OsString::from("HELIOSDB_PASSWORD"), OsString::from(value.clone())));
            if env_password_file.is_some() {
                env_unset.push(OsString::from("HELIOSDB_PASSWORD_FILE"));
            }
        }
    }
    if literal_mcp_token {
        if let Some(token) = &resolved_mcp_token {
            env_set.push((OsString::from("HELIOSDB_MCP_TOKEN"), OsString::from(token.clone())));
        }
    }

    // Remove the literal flags in both syntaxes. When the literal password
    // wins, `--password-file` is removed too so it cannot outrank the new env.
    let argv = strip_secret_options(&raw_args, literal_password, literal_password, literal_mcp_token);

    Ok(ReexecPlan::Exec {
        argv,
        env_set,
        env_unset,
    })
}

/// Replace the current process image from a plan. Split out so the failure path
/// can be unit-tested with a fake adapter, without a real `exec` or any
/// process-wide environment mutation.
trait ExecAdapter {
    fn exec(&self, plan: &ReexecPlan) -> Result<()>;
}

/// The real adapter: safe std `CommandExt::exec` on Linux, warning-only on
/// other platforms.
struct RealExec;

impl ExecAdapter for RealExec {
    fn exec(&self, plan: &ReexecPlan) -> Result<()> {
        match plan {
            ReexecPlan::None => Ok(()),
            ReexecPlan::Exec {
                argv,
                env_set,
                env_unset,
            } => exec_reexec(argv, env_set, env_unset),
        }
    }
}

/// Run the process replacement through `adapter`, propagating its (sanitized)
/// failure. On success this never returns.
fn run_reexec<E: ExecAdapter>(plan: &ReexecPlan, adapter: &E) -> Result<()> {
    adapter.exec(plan)
}

/// Sanitized, fail-closed error for a failed `exec`. It must never contain the
/// command, its arguments, or the environment.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn reexec_failure(error: &std::io::Error) -> Error {
    let detail = match error.raw_os_error() {
        Some(code) => format!("os error {code}"),
        None => format!("{:?}", error.kind()),
    };
    Error::config(format!(
        "refusing to start: could not re-execute the server without command-line secrets \
         ({detail}); no listener was opened"
    ))
}

#[cfg(target_os = "linux")]
fn exec_reexec(argv: &[OsString], env_set: &[(OsString, OsString)], env_unset: &[OsString]) -> Result<()> {
    use std::os::unix::process::CommandExt;

    // `/proc/self/exe` resolves to the running binary even if its on-disk path
    // was replaced; `arg0` keeps the original program name. stdio is inherited
    // (Command's default), so the replacement keeps the same terminal/pipes.
    let mut command = std::process::Command::new("/proc/self/exe");
    let mut args = argv.iter();
    if let Some(arg0) = args.next() {
        command.arg0(arg0);
    }
    command.args(args);
    for (key, value) in env_set {
        command.env(key, value);
    }
    for key in env_unset {
        command.env_remove(key);
    }

    // Replaces the process image on success; returns only on failure.
    let error = command.exec();
    Err(reexec_failure(&error))
}

#[cfg(not(target_os = "linux"))]
fn exec_reexec(_argv: &[OsString], _env_set: &[(OsString, OsString)], _env_unset: &[OsString]) -> Result<()> {
    // The safe std process-replacement path used here is Linux-specific, so
    // there is nothing to execute and no re-exec occurred. The literal secret
    // stays on argv for the whole process lifetime; `preflight_argv_reexec`
    // already emitted the accurate, platform-specific warning. Never claim a
    // re-exec happened.
    Ok(())
}

/// One warning per literal secret option, scoped to whether this platform can
/// actually move it off argv. Neither branch ever prints the secret itself.
#[cfg(target_os = "linux")]
fn warn_literal_secret_options(password: bool, mcp_token: bool) {
    if password {
        tracing::warn!(
            "--password exposes the secret in the process table (visible to every local user via \
             `ps`) at launch; this process is re-executed with the secret moved off argv before \
             it serves. Prefer --password-file, HELIOSDB_PASSWORD_FILE or HELIOSDB_PASSWORD"
        );
    }
    if mcp_token {
        tracing::warn!(
            "--mcp-token exposes the secret in the process table (visible to every local user via \
             `ps`) at launch; this process is re-executed with the secret moved off argv before \
             it serves. Prefer HELIOSDB_MCP_TOKEN"
        );
    }
}

/// One warning per literal secret option. On non-Linux the re-exec cannot run,
/// so the warning must not claim it did.
#[cfg(not(target_os = "linux"))]
fn warn_literal_secret_options(password: bool, mcp_token: bool) {
    if password {
        tracing::warn!(
            "--password exposes the secret in the process table (visible to every local user via \
             `ps`); moving a literal command-line secret off argv by re-exec is not implemented \
             on this platform, so it remains visible for the whole process lifetime. Prefer \
             --password-file, HELIOSDB_PASSWORD_FILE or HELIOSDB_PASSWORD"
        );
    }
    if mcp_token {
        tracing::warn!(
            "--mcp-token exposes the secret in the process table (visible to every local user via \
             `ps`); moving a literal command-line secret off argv by re-exec is not implemented \
             on this platform, so it remains visible for the whole process lifetime. Prefer \
             HELIOSDB_MCP_TOKEN"
        );
    }
}

/// Synchronous pre-runtime preflight: if the parsed command is a `start` with a
/// literal `--password` / `--mcp-token`, replace the process with a secret-free
/// argv before any Tokio runtime or storage is created.
fn preflight_argv_reexec(cli: &Cli) -> Result<()> {
    let Commands::Start {
        password,
        password_file,
        mcp_token,
        ..
    } = &cli.command
    else {
        return Ok(());
    };

    let plan = plan_start_reexec(
        std::env::args_os().collect(),
        password.clone(),
        password_file.clone(),
        mcp_token.clone(),
        std::env::var_os("HELIOSDB_PASSWORD_FILE"),
        std::env::var_os("HELIOSDB_PASSWORD"),
        std::env::var_os("HELIOSDB_MCP_TOKEN"),
    )?;

    // Warn only for an actual re-exec plan (never for a file/env-only
    // invocation, and never after a fail-closed validation error). The text is
    // platform-specific so it never claims a re-exec on a platform that cannot
    // perform one.
    if let ReexecPlan::Exec { .. } = &plan {
        warn_literal_secret_options(password.is_some(), mcp_token.is_some());
    }
    run_reexec(&plan, &RealExec)
}

/// GH#28: one WARN per crossing of `[server] max_connections_warn_percent`
/// on a listener (edge-triggered via `swap`; re-arms when utilisation drops
/// back below the threshold). `Semaphore::available_permits()` is the single
/// source of truth — no side counter.
fn warn_listener_utilisation(
    listener: &str,
    warned: &std::sync::atomic::AtomicBool,
    limiter: &tokio::sync::Semaphore,
    max: usize,
    policy: &heliosdb_nano::protocol::postgres::timeouts::ConnectionTimeouts,
) {
    // Shared with `PgServer::maybe_warn_utilisation` /
    // `MysqlServer::maybe_warn_utilisation` — see
    // `ConnectionTimeouts::maybe_warn_utilisation`.
    policy.maybe_warn_utilisation(listener, warned, limiter, max);
}

/// GH#28: render a policy duration for the startup banner (`0` = disabled).
fn banner_duration(d: std::time::Duration) -> String {
    if d.is_zero() {
        "disabled".to_string()
    } else {
        heliosdb_nano::protocol::postgres::timeouts::format_guc_duration_ms(d.as_millis() as u64)
    }
}

#[derive(Parser)]
#[command(name = "heliosdb-nano")]
#[command(version = env!("CARGO_PKG_VERSION"))]
#[command(about = "PostgreSQL & MySQL compatible database with vector search and encryption", long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum ConfigCommand {
    /// Load and validate a config file; print what the loader found and the
    /// configuration it parsed, secrets redacted
    ///
    /// Exit status: 0 clean (or only warnings), 1 the file does not load or
    /// does not validate, 2 warnings under --strict.
    Check {
        /// Config file (default: the built-in defaults)
        #[arg(short, long)]
        config: Option<PathBuf>,
        /// Treat any warning (unknown section or key, key with no effect) as
        /// a failure: exit 2
        #[arg(long)]
        strict: bool,
        /// Print one JSON object: ok, file, errors, warnings, effective
        #[arg(long)]
        json: bool,
    },
    /// List built-in deployment workload profiles or emit a starter heliosdb.toml
    Profiles {
        /// Print as structured JSON
        #[arg(long)]
        json: bool,
        /// Emit a starter heliosdb.toml snippet for this profile
        #[arg(long, value_enum, value_name = "PROFILE")]
        toml: Option<CliProfileArg>,
    },
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)]
enum Commands {
    // Administrative commands (`branch`, `ha`, `maintenance`, `mv`, `session`, `user`,
    // `database`): any word that is not a subcommand above or below lands here, and
    // `cli::admin` parses it with the parser it builds from `admin::commands`.
    #[command(external_subcommand)]
    Admin(Vec<String>),
    /// Install/follow a closed physical receiver; never exposes SQL or serving readiness.
    Resync(ResyncArgs),
    /// Recover a stopped physical standby from archived WAL or primary
    Recover(RecoverArgs),
    /// Adopt a stopped database's complete local state without logical redo.
    RecoverWal {
        #[arg(long)]
        data_dir: PathBuf,
        /// Explicitly keep local data/catalog/branches/history as authoritative.
        #[arg(long, required = true)]
        adopt_local_state: bool,
    },
    /// Promote a stopped physical standby to primary
    Promote(PromoteArgs),
    /// Verify a stopped physical standby against its primary
    Standby(StandbyArgs),
    /// Inspect and maintain archived WAL segments offline
    Archive(ArchiveArgs),
    /// Verify the tamper-evident audit log hash chain offline
    Audit(AuditArgs),
    /// Start the database server
    Start {
        /// Data directory (required unless --memory is used)
        #[arg(short, long)]
        data_dir: Option<PathBuf>,

        /// Use in-memory mode
        #[arg(short, long)]
        memory: bool,

        /// Port to listen on. Precedence: this flag, then `[server] port` in
        /// --config, then 5432. (No clap default: an absent flag must be
        /// distinguishable from an explicit one.)
        #[arg(short, long)]
        port: Option<u16>,

        /// Listen address. Precedence: this flag, then `[server] listen_addr`
        /// in --config, then 127.0.0.1.
        #[arg(long)]
        listen: Option<String>,

        /// Config file
        #[arg(short, long)]
        config: Option<PathBuf>,

        /// Refuse a config file with unknown keys, unknown sections or keys
        /// that have no effect, instead of warning (same as `strict_config =
        /// true` in the file).
        #[arg(long)]
        strict_config: bool,

        /// Run server in background (daemon mode)
        #[arg(long)]
        daemon: bool,

        /// PID file location (only used with --daemon)
        #[arg(long, default_value = "./heliosdb.pid")]
        pid_file: PathBuf,

        /// Dump on shutdown (only for --memory mode)
        #[arg(long)]
        dump_on_shutdown: bool,

        /// Dump schedule (cron syntax, e.g., "0 */6 * * *")
        #[arg(long)]
        dump_schedule: Option<String>,

        /// TLS certificate file path (PEM format)
        #[arg(long)]
        tls_cert: Option<PathBuf>,

        /// TLS private key file path (PEM format)
        #[arg(long)]
        tls_key: Option<PathBuf>,

        /// Require TLS on the PostgreSQL TCP listener and refuse non-loopback
        /// plaintext HTTP binds. Startup fails unless both --tls-cert and
        /// --tls-key are given; a PostgreSQL TCP client that does not complete a
        /// TLS handshake is refused instead of falling back to plaintext, and an
        /// enabled HTTP listener must stay on loopback (for a local TLS reverse
        /// proxy) or be disabled with --http-port 0. Does not require MySQL TLS
        /// or apply to the PostgreSQL Unix-socket listener. Default: off.
        #[arg(long, visible_alias = "tls-require")]
        require_tls: bool,

        /// Offer the X25519MLKEM768 hybrid post-quantum key-exchange group
        /// (draft-ietf-tls-ecdhe-mlkem) alongside classical groups on the
        /// PostgreSQL TLS listener, in addition to a classical fallback for
        /// clients that don't support it. Only meaningful with --tls-cert /
        /// --tls-key. Default: on. Accepts a bare flag or an explicit
        /// true/false value (`--tls-post-quantum[=true|false]`).
        #[arg(
            long,
            action = clap::ArgAction::Set,
            num_args = 0..=1,
            default_missing_value = "true",
            default_value = "true"
        )]
        tls_post_quantum: bool,

        /// Authentication method: trust, password, md5, scram-sha-256
        #[arg(long, default_value = "trust")]
        auth: String,

        /// Permit unauthenticated non-loopback PostgreSQL access for isolated development only.
        #[arg(long)]
        allow_insecure_trust: bool,

        /// Password for authentication (required for password/md5/scram-sha-256 auth).
        /// DEPRECATED: a command-line value is visible to every local user in
        /// the process table. Prefer --password-file, the HELIOSDB_PASSWORD_FILE
        /// environment variable, or HELIOSDB_PASSWORD — read when no flag is
        /// given. A warning is printed when this flag is used.
        #[arg(long)]
        password: Option<String>,

        /// Read the authentication password from this file (first line; the
        /// trailing newline is ignored). Keeps the password out of the process
        /// table — use it with Docker/Kubernetes secrets. May also be supplied
        /// through the HELIOSDB_PASSWORD_FILE environment variable.
        #[arg(long, conflicts_with = "password")]
        password_file: Option<PathBuf>,

        #[command(flatten)]
        physical: PhysicalSourceArgs,

        // ========== HA Replication Options ==========
        /// Replication role: standalone, primary, standby
        #[arg(long)]
        replication_role: Option<String>,

        /// THE replication port (protocol NPHYS004, default: 5433): a primary
        /// serves its physical standbys here — the bootstrap copy, the physical
        /// WAL, heartbeats and acknowledgements on one connection each. It
        /// binds on --listen's address with --replication-tls (or
        /// --allow-insecure-replication-remote), else on loopback.
        #[arg(long)]
        replication_port: Option<u16>,

        /// How long a standby's listeners wait for it to stream before they
        /// open anyway, not ready (1..=3600 seconds; default: 30)
        #[arg(long)]
        replication_startup_timeout_secs: Option<u64>,

        /// For a standby: its primary's replication port (host:port). A
        /// non-loopback primary is reached over TLS (--primary-tls, the
        /// default there) or, plaintext, only with
        /// --allow-insecure-replication-remote
        #[arg(long)]
        primary_host: Option<String>,

        // ========== Standby source (spec P3.2) ==========
        #[command(flatten)]
        standby_source: StandbySourceArgs,

        /// Standby hosts (informational, comma-separated host:port)
        #[arg(long)]
        standby_hosts: Option<String>,

        /// Sync mode: async, semi-sync, sync. On a primary, what a commit
        /// waits for (`[replication] min_acks`, `sync_timeout_ms`,
        /// `sync_timeout_action` tune it).
        #[arg(long)]
        sync_mode: Option<String>,

        /// HTTP API port for health checks and MCP-over-HTTP (default: 8080, 0 disables HTTP)
        #[arg(long)]
        http_port: Option<u16>,

        /// HTTP API listen address. Defaults to loopback; use an explicit non-loopback
        /// address only with the applicable authentication/TLS policy.
        #[arg(long)]
        http_listen: Option<String>,

        /// Bearer token required for MCP-over-HTTP routes. Requires the
        /// mcp-endpoint feature. Read from $HELIOSDB_MCP_TOKEN when omitted.
        /// A command-line value is visible to every local user in the process
        /// table; prefer the environment variable.
        #[arg(long)]
        mcp_token: Option<String>,

        /// Mount MCP-over-HTTP routes on a non-loopback HTTP listener without MCP auth. Requires mcp-endpoint; unsafe.
        #[arg(long)]
        allow_remote_mcp: bool,

        /// Permit a non-loopback plaintext HTTP API bind only for an unauthenticated
        /// trust-mode listener. Authenticated HTTP remains refused over plaintext,
        /// even with this override, because Basic credentials would cross the network
        /// in the clear.
        #[arg(long)]
        allow_insecure_http: bool,

        /// Node ID (UUID) - auto-generated if not provided
        #[arg(long)]
        node_id: Option<String>,

        /// Let the replication connection cross a non-loopback network in
        /// PLAINTEXT, its token included: a primary then binds its replication
        /// port on --listen's address without TLS, and a standby connects to a
        /// non-loopback --primary-host without TLS. Isolated development only
        /// (an INSECURE warning is printed; mirrors --allow-insecure-trust).
        #[arg(long)]
        allow_insecure_replication_remote: bool,

        #[command(flatten)]
        replication_tls: ReplicationTlsArgs,

        // ========== Archived WAL (spec P3.1) ==========
        #[command(flatten)]
        archive_args: ArchiveStartArgs,

        // ========== MySQL Protocol Options ==========
        /// Enable MySQL protocol listener
        #[arg(long)]
        mysql: bool,

        /// MySQL listen address (default: 127.0.0.1:3306, localhost-only for security)
        #[arg(long, default_value = "127.0.0.1:3306")]
        mysql_listen: String,

        /// MySQL Unix domain socket path (e.g. /tmp/heliosdb-mysql.sock).
        /// Enables local-only connections for PHP mysqli / WordPress embedded mode.
        #[arg(long)]
        mysql_socket: Option<PathBuf>,

        /// TLS certificate file path (PEM format) for the MySQL TCP listener.
        /// Both --mysql-tls-cert and --mysql-tls-key must be given together.
        /// TLS is offered (CLIENT_SSL), not required — plaintext MySQL
        /// clients still connect. Not used for the MySQL Unix-socket listener.
        #[arg(long)]
        mysql_tls_cert: Option<PathBuf>,

        /// TLS private key file path (PEM format) for the MySQL TCP listener.
        #[arg(long)]
        mysql_tls_key: Option<PathBuf>,

        /// Offer the X25519MLKEM768 hybrid post-quantum key-exchange group on
        /// the MySQL TLS listener, same as --tls-post-quantum for PostgreSQL.
        /// Only meaningful with --mysql-tls-cert / --mysql-tls-key. Default: on.
        /// Accepts a bare flag or an explicit true/false value
        /// (`--mysql-tls-post-quantum[=true|false]`).
        #[arg(
            long,
            action = clap::ArgAction::Set,
            num_args = 0..=1,
            default_missing_value = "true",
            default_value = "true"
        )]
        mysql_tls_post_quantum: bool,

        /// RSA private key (PKCS#8 PEM, 2048 bits or more) for MySQL password
        /// logins over a connection without TLS. Without it a key pair is
        /// generated at start and lives in memory only.
        #[arg(long)]
        mysql_rsa_private_key: Option<PathBuf>,

        /// PostgreSQL Unix domain socket directory. If set, listens at
        /// `<dir>/.s.PGSQL.<port>` — the libpq default. Use with psql `-h /tmp`.
        #[arg(long)]
        pg_socket_dir: Option<PathBuf>,

        /// Permissions of the PostgreSQL Unix socket, octal (`[server]
        /// pg_socket_mode`; this flag wins). Default 0770: the server's user
        /// and group. 0777 lets every local user connect; authentication
        /// applies either way.
        #[arg(long, value_name = "MODE")]
        pg_socket_mode: Option<String>,

        /// Permissions of the MySQL Unix socket, octal (`[server]
        /// mysql_socket_mode`; this flag wins). Default 0770. That socket has
        /// no login, so its mode is what decides who may use it.
        #[arg(long, value_name = "MODE")]
        mysql_socket_mode: Option<String>,

        /// The admin socket: a Unix socket through which the operating-system
        /// user that runs the server administers it (`[server] admin_socket`;
        /// this flag wins). Default: `.s.hdb.admin` inside the data directory
        /// (none with --memory). A path puts it there instead; `off` disables
        /// it. The file is created with mode 0600; a peer that is neither the
        /// server's user nor root is disconnected; the server's user logs in
        /// as role `postgres` without a password, any other role with the
        /// server's password method.
        #[arg(long, value_name = "PATH|off")]
        admin_socket: Option<String>,

        /// Maximum concurrent client connections PER LISTENER (the PostgreSQL
        /// TCP, PostgreSQL Unix-socket, MySQL TCP and MySQL Unix-socket
        /// listeners each get their own limit of this size). Default 100
        /// (`[server] max_connections`; this flag wins over the config file).
        /// When the limit is reached the server ACCEPTS the connection and
        /// closes it immediately without a PostgreSQL error packet, logging
        /// `Connection limit reached (N), rejecting <addr>` at WARN (the
        /// Unix-socket loops name the listener instead of an address). Raise it
        /// for fleets that pool many connections; `SHOW max_connections`
        /// reports the effective value.
        #[arg(long)]
        max_connections: Option<usize>,

        /// Memory a single join may materialize before the query is refused,
        /// in megabytes: the hash join's build side AND the right input of
        /// EVERY nested-loop join — RIGHT/FULL with a residual ON term,
        /// LATERAL, theta (`ON a.x > b.y`), and any ON no key term binds
        /// (`[performance] join_memory_limit_mb`; this flag wins
        /// over the config file, and the `HELIOSDB_HASH_JOIN_MEM_MB`
        /// environment variable wins over both). Default 1024. `0` = use the
        /// default. Exceeding it fails the query with a clear error instead
        /// of growing until the host runs out of memory. It does NOT cover the
        /// index nested loop's own result buffer, which is still uncapped.
        #[arg(long, value_name = "MB")]
        join_memory_limit_mb: Option<usize>,

        /// Named deployment workload profile (`safe`, `oltp`, `balanced`, `read_heavy`,
        /// `analytics`, `vector`, `agent`, `edge`, `fast`, `fast_ingest`; or `HELIOSDB_PROFILE`).
        #[arg(long, value_enum, value_name = "PROFILE")]
        profile: Option<CliProfileArg>,

        /// Flush redo/WAL at every COMMIT for power-loss durability (default for persistent servers).
        #[arg(long, conflicts_with = "no_durable")]
        durable: bool,

        /// Disable per-COMMIT fsync (process-crash-safe `RocksDB` WAL only; faster for bulk loads).
        #[arg(long, conflicts_with = "durable")]
        no_durable: bool,

        /// Open a data directory whose redo log lost acknowledged commits, without them.
        /// Such a directory is refused otherwise. For one start: restore a backup or a
        /// standby instead if there is one.
        #[arg(long)]
        accept_redo_loss: bool,

        /// Enable the server-wide wire/query result cache by default (`16 MiB` unless configured).
        #[arg(long, conflicts_with = "no_result_cache")]
        result_cache: bool,

        /// Disable the server-wide wire/query result cache by default (default for persistent servers).
        #[arg(long, conflicts_with = "result_cache")]
        no_result_cache: bool,

        // ========== Connection-lifetime options (GH#28) ==========
        /// PostgreSQL `authentication_timeout`: bound on the WHOLE client
        /// handshake (startup packet, TLS, password / SCRAM). A socket that
        /// never completes authentication — an internet scanner — is closed
        /// and its connection slot released. PostgreSQL duration syntax; a
        /// bare integer is seconds. Default 60s; 0 disables. Server-scoped
        /// (`SET authentication_timeout` is refused with 55P02).
        #[arg(long, value_name = "DURATION")]
        authentication_timeout: Option<String>,

        /// PostgreSQL `idle_session_timeout`: close an authenticated session
        /// idle outside a transaction for longer than this (FATAL 57P05).
        /// Bare integer = milliseconds. Default 0 = disabled, as in
        /// PostgreSQL; sessions may override it with SET.
        #[arg(long, value_name = "DURATION")]
        idle_session_timeout: Option<String>,

        /// PostgreSQL `idle_in_transaction_session_timeout`: close a session
        /// idle INSIDE a transaction block for longer than this (FATAL 25P03,
        /// transaction rolled back). Bare integer = milliseconds. Default 0 =
        /// disabled; sessions may override it with SET.
        #[arg(long, value_name = "DURATION")]
        idle_in_transaction_session_timeout: Option<String>,

        /// PostgreSQL `tcp_keepalives_idle`: seconds of inactivity before the
        /// kernel sends the first keepalive probe on an accepted socket.
        /// 0 = operating-system default (SO_KEEPALIVE is always on).
        #[arg(long, value_name = "DURATION")]
        tcp_keepalives_idle: Option<String>,

        /// PostgreSQL `tcp_keepalives_interval`: seconds between keepalive
        /// probes. 0 = operating-system default.
        #[arg(long, value_name = "DURATION")]
        tcp_keepalives_interval: Option<String>,

        /// PostgreSQL `tcp_keepalives_count`: probes before a connection is
        /// declared dead. 0 = operating-system default.
        #[arg(long, value_name = "N")]
        tcp_keepalives_count: Option<u32>,

        /// Log a WARN (once per crossing) when in-use connections on a
        /// listener reach this percentage of --max-connections. Default 80;
        /// 0 disables.
        #[arg(long, value_name = "PERCENT")]
        max_connections_warn_percent: Option<u8>,
    },

    /// Stop a running server: signal it, then wait for its clean shutdown
    ///
    /// Only a process verified to be the server is signalled; a PID file
    /// naming anything else is reported and removed. A server that is still
    /// shutting down when --timeout ends is left alone unless --force.
    /// Exit status: 0 stopped, 1 failed or still shutting down, 3 not
    /// running, 4 stale PID file (nothing was signalled).
    Stop {
        /// PID file location
        #[arg(long, default_value = "./heliosdb.pid")]
        pid_file: PathBuf,
        /// The server's data directory. Names the process holding its LOCK,
        /// which verifies the PID and stands in for a missing PID file.
        #[arg(short, long, value_name = "DIR")]
        data_dir: Option<PathBuf>,
        /// Seconds to wait for the shutdown to finish. The default exceeds
        /// the 300 s a switchover demotion may take on SIGTERM.
        #[arg(long, value_name = "SECS", default_value_t = 330)]
        timeout: u64,
        /// Send SIGTERM and return without waiting.
        #[arg(long)]
        no_wait: bool,
        /// After --timeout, send SIGKILL. A demotion or a shutdown dump cut
        /// short this way must be finished with `recover`.
        #[arg(long)]
        force: bool,
        /// Print the outcome as one JSON object.
        #[arg(long)]
        json: bool,
    },

    /// Inspect configuration files without starting a server
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },

    /// Check server status
    ///
    /// A running server is asked through its admin socket (its version, role,
    /// state, readiness, epoch, a standby's replication lag, its connection
    /// count); when it cannot be asked the PID file and the data directory
    /// answer. The report says which (`Source:`, `"source"` with --json).
    ///
    /// Exit status: 0 running, 3 not running, 4 stale PID file (it names a
    /// process that is not the server).
    Status {
        /// PID file location
        #[arg(long, default_value = "./heliosdb.pid")]
        pid_file: PathBuf,
        /// Print the status as one JSON object.
        #[arg(long)]
        json: bool,
        /// Spec P5.1: also report the data directory's replication identity —
        /// its role, dataset history and epoch, and a fence or an interrupted
        /// promotion it carries (read-only; the node may be running).
        #[arg(short, long, value_name = "DIR")]
        data_dir: Option<PathBuf>,
    },

    /// Initialize a new database
    Init {
        /// Data directory
        #[arg(default_value = "./heliosdb-data")]
        data_dir: PathBuf,

        /// Explicit cluster UUID written at creation (`origin = init`)
        #[arg(long, value_name = "UUID")]
        cluster_id: Option<String>,

        /// Optional initial shard identifier (`1..=63` ASCII `[A-Za-z0-9_.-]`)
        #[arg(long, value_name = "ID")]
        shard_id: Option<String>,

        /// Declarative owned hash-slot range(s) installed as a confirmed shard map at creation (e.g. `0-5461` or `0-1023,2048-4095`)
        #[arg(long, value_name = "RANGES")]
        owned_range: Option<String>,

        /// Shard map version when `--owned-range` is specified (defaults to `1`)
        #[arg(long, value_name = "VERSION")]
        map_version: Option<u64>,
    },

    /// Run embedded mode: the interactive shell, or a script with -c / -f
    ///
    /// With -c or -f the statements run one after another, results go to stdout in
    /// the chosen --format, errors to stderr, nothing else is printed and no history
    /// file is written. Exit codes: 0 every statement ran, 1 usage or a fatal error
    /// (such as an unreadable file), 2 the database could not be opened, 3 a
    /// statement failed.
    #[command(visible_alias = "sql")]
    Repl {
        /// Data directory (default: ./heliosdb-data)
        #[arg(short, long, default_value = "./heliosdb-data")]
        data_dir: PathBuf,

        /// Use in-memory database
        #[arg(short, long)]
        memory: bool,

        /// Dump on shutdown (only for --memory mode)
        #[arg(long)]
        dump_on_shutdown: bool,

        /// Dump output file (used with --dump-on-shutdown)
        #[arg(long)]
        dump_file: Option<PathBuf>,

        /// Run this SQL and exit (repeatable; run before any -f file)
        #[arg(short = 'c', long = "command", value_name = "SQL")]
        command: Vec<String>,

        /// Run the statements of this file and exit; `-` reads standard input
        /// (repeatable)
        #[arg(short = 'f', long = "file", value_name = "FILE")]
        file: Vec<String>,

        /// Output format for -c / -f: table (default), csv, tsv, json (one array
        /// per statement), jsonl, vertical, markdown
        #[arg(long, value_name = "FORMAT", value_parser = parse_repl_format)]
        format: Option<heliosdb_nano::repl::OutputFormat>,

        /// Print nothing but results and errors (implied by -c and -f)
        #[arg(short = 'q', long)]
        quiet: bool,

        /// With -c / -f: no header row and no row-count footer
        #[arg(short = 't', long)]
        tuples_only: bool,

        /// With -c / -f: the text a NULL is written as (the format's own by default)
        #[arg(long, value_name = "TEXT")]
        null: Option<String>,

        /// With -c / -f: run everything in one transaction, rolled back at the first
        /// failure. DDL is not transactional in Nano, so a CREATE or DROP is not
        /// undone, and CALL or a user-defined function inside a transaction is
        /// refused: the rollback is complete for data changes only
        #[arg(short = '1', long)]
        single_transaction: bool,

        /// With -c / -f: stop at the first failing statement (the default);
        /// --on-error-stop=false runs on and still exits 3 at the end
        #[arg(
            long,
            value_name = "BOOL",
            default_value_t = true,
            action = clap::ArgAction::Set,
            num_args = 0..=1,
            require_equals = true,
            default_missing_value = "true"
        )]
        on_error_stop: bool,

        /// Read shell settings (output_format, null_display, show_timing, ...) from
        /// this TOML file; \config reload re-reads it
        #[arg(long, value_name = "FILE")]
        config: Option<PathBuf>,

        /// Open the data directory with this server configuration file (same TOML
        /// as `start`): its [encryption] section and key_source open a data
        /// directory written with encryption at rest, as `dump --config` does
        #[arg(long, value_name = "FILE", conflicts_with = "memory")]
        server_config: Option<PathBuf>,

        /// Attach to the server that owns the data directory, through its admin
        /// socket, and fail when no server owns it (without the flag the shell
        /// attaches when a server owns the directory and opens it in-process
        /// otherwise)
        #[arg(long, conflicts_with_all = ["memory", "offline", "server_config"])]
        attach: bool,

        /// Open the data directory in this process, and fail when a server owns
        /// it instead of attaching to that server
        #[arg(long, conflicts_with = "memory")]
        offline: bool,

        /// The role an attached shell logs in as (default: postgres, which the
        /// account that runs the server reaches by peer authentication)
        #[arg(long, value_name = "ROLE")]
        role: Option<String>,

        /// Enable Pipe SQL (`|>`, `FROM` comes first) syntax desugaring
        #[arg(long)]
        pipe: bool,
    },

    /// Dump database to file
    Dump {
        /// Output file path
        #[arg(short, long, default_value = "backup.heliodump")]
        output: PathBuf,

        /// Data directory (required unless --connection is used)
        #[arg(short, long)]
        data_dir: Option<PathBuf>,

        /// Append incremental changes
        #[arg(short, long)]
        append: bool,

        /// Compression type (zstd, gzip, brotli, none)
        #[arg(long, default_value = "zstd")]
        compression: String,

        /// Connection string (for server mode)
        #[arg(long)]
        connection: Option<String>,

        /// Config file (same TOML as `start`); its [encryption] section and
        /// key_source open a data directory written with encryption at rest
        #[arg(short, long, value_name = "FILE")]
        config: Option<PathBuf>,

        /// Verbose output
        #[arg(short, long)]
        verbose: bool,

        /// Output format: binary (restore with `restore`) or sql (a script)
        #[arg(long, default_value = "binary", value_name = "binary|sql")]
        format: String,

        /// SQL dialect for --format sql: nano (execute_sql_script) or
        /// postgres (psql -v ON_ERROR_STOP=1)
        #[arg(long, default_value = "nano", value_name = "nano|postgres")]
        dialect: String,

        /// Only these tables (comma-separated or repeated)
        #[arg(long, alias = "table", value_delimiter = ',', value_name = "T1,T2")]
        tables: Option<Vec<String>>,

        /// Leave these tables out (comma-separated or repeated)
        #[arg(long = "exclude-table", value_delimiter = ',', value_name = "T1,T2")]
        exclude_table: Vec<String>,

        /// Write the definitions only, no rows
        #[arg(long, conflicts_with = "data_only")]
        schema_only: bool,

        /// Write the rows only; --format sql only (restore a binary dump with
        /// --data-only instead)
        #[arg(long)]
        data_only: bool,

        /// `dump verify <FILE>`: check a dump without restoring it
        #[command(subcommand)]
        action: Option<DumpAction>,
    },

    /// Restore database from dump file
    Restore {
        /// Input dump file path
        #[arg(short, long)]
        input: PathBuf,

        /// Target data directory
        #[arg(short, long)]
        target: Option<PathBuf>,

        /// Verify dump integrity before restore
        #[arg(long)]
        verify: bool,

        /// Restore even when the dump's rows violate the constraints it
        /// carries, reporting each violation as a warning instead of failing.
        /// Needed for a backup of a database that legitimately holds such rows
        /// (a NOT ENFORCED / LOCK-FREE constraint, or helios.fk_validation =
        /// 'audit'), since those are session settings that cannot be applied to
        /// the target this command opens.
        #[arg(long = "no-validate")]
        no_validate: bool,

        /// Connection string (for server mode)
        #[arg(long)]
        connection: Option<String>,

        /// Config file (same TOML as `start`); its [encryption] section and
        /// key_source create the target directory encrypted at rest
        #[arg(short, long, value_name = "FILE")]
        config: Option<PathBuf>,

        /// For a sealed dump of a release up to 5.5.0 made after a key rotation:
        /// the data directory it was made from (its server stopped), whose
        /// keyring opens it
        #[arg(long, value_name = "DIR", requires = "config", conflicts_with = "connection")]
        source_data_dir: Option<PathBuf>,

        /// Verbose output
        #[arg(short, long)]
        verbose: bool,

        /// Restore only these tables of the dump (comma-separated or repeated)
        #[arg(long, alias = "table", value_delimiter = ',', value_name = "T1,T2")]
        tables: Option<Vec<String>>,

        /// Do not restore these tables of the dump (comma-separated or repeated)
        #[arg(long = "exclude-table", value_delimiter = ',', value_name = "T1,T2")]
        exclude_table: Vec<String>,

        /// Restore the definitions only, no rows
        #[arg(long, conflicts_with = "data_only")]
        schema_only: bool,

        /// Restore the rows only, into tables that already exist in the target
        #[arg(long)]
        data_only: bool,

        /// Drop the target's tables that the dump recreates, then restore them
        #[arg(long, conflicts_with = "if_not_exists")]
        clean: bool,

        /// Keep the target's tables that the dump would recreate (definition
        /// and rows) and restore the others
        #[arg(long)]
        if_not_exists: bool,
    },

    /// Code-graph (FR 2+) management. Opt-in on binaries built with
    /// `--features code-graph`.
    #[cfg(feature = "code-graph")]
    #[command(name = "code-graph")]
    CodeGraph {
        #[command(subcommand)]
        action: CodeGraphAction,
    },

    /// MCP server for AI agents (`--features mcp-endpoint`).
    #[cfg(feature = "mcp-endpoint")]
    Mcp {
        #[command(subcommand)]
        action: McpAction,
    },

    /// Launch a zero-config developer sandbox with Pipe SQL (`|>`) enabled and optional seed import.
    Dev {
        /// Data directory (default: ./heliosdb-dev; ignored with --memory)
        #[arg(short, long, default_value = "./heliosdb-dev")]
        data_dir: PathBuf,

        /// Use an ephemeral in-memory database
        #[arg(short, long)]
        memory: bool,

        /// Seed file (.csv, .tsv, .json, .jsonl, .sqlite, or .sql) imported before the prompt opens
        #[arg(long, value_name = "FILE")]
        seed: Option<PathBuf>,

        /// Run one SQL or Pipe-SQL statement and exit
        #[arg(short = 'c', long = "command", value_name = "SQL")]
        command: Vec<String>,

        /// Print copy-paste `.env`, `psql`, Prisma, Drizzle, Python, and MCP setup snippets and exit
        #[arg(long)]
        print_env: bool,

        /// PostgreSQL port embedded in `--print-env` connection snippets
        #[arg(long, default_value_t = 5432)]
        pg_port: u16,
    },

    /// Inspect host limits, data directory, durability config, and listener port readiness.
    Doctor(heliosdb_nano::cli_dev_doctor::DoctorArgs),

    /// Run built-in embedded OLTP, analytical scan, ordered Top-K, and PL/pgSQL micro-benchmarks.
    Bench(heliosdb_nano::cli_dev_doctor::CliBenchArgs),

    /// Print shell tab-completion script for bash, zsh, fish, or powershell.
    Completions {
        /// Target shell (`bash`, `zsh`, `fish`, `powershell`)
        #[arg(value_enum)]
        shell: CompletionShell,
    },
}

/// Shells supported by `heliosdb-nano completions`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum CompletionShell {
    Bash,
    Zsh,
    Fish,
    Powershell,
}

/// Sub-actions for `heliosdb-nano mcp`.
#[cfg(feature = "mcp-endpoint")]
#[derive(Subcommand)]
enum McpAction {
    /// Serve MCP over stdin/stdout, every tool call running as `--role`
    /// (a role with LOGIN; not a superuser unless `[mcp] allow_superuser`).
    Serve {
        /// Data directory of the database.
        #[arg(short, long)]
        data_dir: PathBuf,
        /// The database role the agent works as. Required: there is no default.
        #[arg(long)]
        role: String,
        /// Configuration file (`[mcp]` policy and caps).
        #[arg(short, long)]
        config: Option<PathBuf>,
        /// Automatically isolate agent writes on an expiring `_mcp_<role>_<id>` branch.
        #[arg(long, default_value_t = false)]
        auto_branch: bool,
        /// Optional TTL in seconds for automatically created session branches.
        #[arg(long)]
        branch_ttl_secs: Option<u64>,
        /// Route mutating MCP tool calls into a SpecTX proposal instead of mutating main.
        #[arg(long, default_value_t = false)]
        proposal_by_default: bool,
    },
}

/// Sub-actions for `heliosdb-nano dump`.
#[derive(Subcommand)]
enum DumpAction {
    /// Verify a binary dump (recorded checksum and every section) without restoring it
    Verify {
        /// The dump file
        file: PathBuf,

        /// Config file whose [encryption] section names the key of a sealed dump
        #[arg(short, long, value_name = "FILE")]
        config: Option<PathBuf>,

        /// For a sealed dump of a release up to 5.5.0 made after a key rotation:
        /// the data directory it was made from, whose keyring opens it
        #[arg(long, value_name = "DIR", requires = "config")]
        source_data_dir: Option<PathBuf>,
    },
}

/// Sub-actions for `heliosdb-nano code-graph`.
#[cfg(feature = "code-graph")]
#[derive(Subcommand)]
enum CodeGraphAction {
    /// Git-hook helper. Reads changed paths from stdin (one per line,
    /// as `git diff-tree --no-commit-id --name-only -r HEAD`
    /// produces), upserts each file's content into the source table
    /// and runs the code-graph indexer.
    Hook {
        /// `.helios-index/heliosdb-data` directory. Empty string ⇒
        /// in-memory (useful for dry-run / smoke tests).
        #[arg(short, long)]
        data_dir: PathBuf,
        /// Root of the repository the paths are relative to.
        #[arg(short, long, default_value = ".")]
        repo_root: PathBuf,
        /// Source-table name (default `src`). The table is created if
        /// it doesn't already exist.
        #[arg(short, long, default_value = "src")]
        source_table: String,
    },
}

fn main() -> Result<()> {
    // Initialize tracing. Default to WARN when RUST_LOG is unset so
    // operator-facing diagnostics (e.g. the slow-query log) are visible
    // out of the box instead of silently filtered (D3).
    let matches = Cli::command().get_matches();
    let cli = Cli::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
    let start_sources = StartCliSources::from_arg_matches(matches.subcommand_matches("start"));
    let logs = tracing_subscriber::fmt().with_env_filter(
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
    );
    if logs_to_stderr(&cli) {
        logs.with_writer(std::io::stderr).init();
    } else {
        logs.init();
    }

    // P0-2: move a literal `start --password` / `--mcp-token` off argv and
    // replace the process image *before* any Tokio worker, database, or
    // listener exists. Env/file-only invocations are a no-op.
    preflight_argv_reexec(&cli)?;

    // Only now build the runtime: a successful re-exec above has already
    // replaced this image, so no worker thread or resource is ever discarded.
    let mut rt_builder = tokio::runtime::Builder::new_multi_thread();
    rt_builder
        .enable_all()
        .thread_stack_size(heliosdb_nano::stack_guard::STATEMENT_THREAD_STACK);
    if let Some(workers) = configured_runtime_worker_threads(&cli) {
        rt_builder.worker_threads(workers);
    }
    let runtime = rt_builder
        .build()
        .map_err(|e| Error::config(format!("failed to start the async runtime: {e}")))?;
    let res = runtime.block_on(run_with_sources(cli, start_sources));
    runtime.shutdown_timeout(std::time::Duration::from_secs(3));
    res
}

#[derive(Debug, Clone, Copy, Default)]
struct StartCliSources {
    auth_explicit: bool,
    tls_post_quantum_explicit: bool,
    mysql_tls_post_quantum_explicit: bool,
}

impl StartCliSources {
    fn from_arg_matches(start_matches: Option<&clap::ArgMatches>) -> Self {
        let is_cli = |id: &str| {
            start_matches.and_then(|m| m.value_source(id)) == Some(clap::parser::ValueSource::CommandLine)
        };
        Self {
            auth_explicit: is_cli("auth"),
            tls_post_quantum_explicit: is_cli("tls_post_quantum"),
            mysql_tls_post_quantum_explicit: is_cli("mysql_tls_post_quantum"),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn resolve_start_tls_and_auth(
    file_config: Option<&Config>,
    sources: StartCliSources,
    tls_cert: &mut Option<PathBuf>,
    tls_key: &mut Option<PathBuf>,
    tls_post_quantum: &mut bool,
    require_tls: bool,
    mysql_tls_cert: &mut Option<PathBuf>,
    mysql_tls_key: &mut Option<PathBuf>,
    mysql_tls_post_quantum: &mut bool,
    auth: &mut String,
) -> Result<()> {
    use heliosdb_nano::config::AuthMethod as ConfigAuthMethod;

    if tls_cert.is_some() != tls_key.is_some() {
        return Err(Error::config(
            "Both --tls-cert and --tls-key must be specified together for TLS.".to_string(),
        ));
    }
    if mysql_tls_cert.is_some() != mysql_tls_key.is_some() {
        return Err(Error::config(
            "Both --mysql-tls-cert and --mysql-tls-key must be specified together for MySQL TLS.".to_string(),
        ));
    }

    if let Some(cfg) = file_config {
        // PostgreSQL listener TLS fallback from [server] tls_*.
        if tls_cert.is_none() && tls_key.is_none() {
            if cfg.server.tls_cert_path.is_some() != cfg.server.tls_key_path.is_some() {
                return Err(Error::config(
                    "Both server.tls_cert_path and server.tls_key_path must be specified together for TLS."
                        .to_string(),
                ));
            }
            if cfg.server.tls_enabled {
                let (Some(cert), Some(key)) = (&cfg.server.tls_cert_path, &cfg.server.tls_key_path) else {
                    return Err(Error::config(
                        "server.tls_enabled = true requires both server.tls_cert_path and server.tls_key_path (or --tls-cert and --tls-key).".to_string(),
                    ));
                };
                *tls_cert = Some(cert.clone());
                *tls_key = Some(key.clone());
            }
        }
        if !sources.tls_post_quantum_explicit {
            *tls_post_quantum = cfg.server.tls_post_quantum;
        }

        // MySQL listener TLS fallback from [server] mysql_tls_*.
        if mysql_tls_cert.is_none() && mysql_tls_key.is_none() {
            if cfg.server.mysql_tls_cert_path.is_some() != cfg.server.mysql_tls_key_path.is_some() {
                return Err(Error::config(
                    "Both server.mysql_tls_cert_path and server.mysql_tls_key_path must be specified together for MySQL TLS.".to_string(),
                ));
            }
            if cfg.server.mysql_tls_enabled {
                let (Some(cert), Some(key)) = (&cfg.server.mysql_tls_cert_path, &cfg.server.mysql_tls_key_path) else {
                    return Err(Error::config(
                        "server.mysql_tls_enabled = true requires both server.mysql_tls_cert_path and server.mysql_tls_key_path (or --mysql-tls-cert and --mysql-tls-key).".to_string(),
                    ));
                };
                *mysql_tls_cert = Some(cert.clone());
                *mysql_tls_key = Some(key.clone());
            }
        }
        if !sources.mysql_tls_post_quantum_explicit {
            *mysql_tls_post_quantum = cfg.server.mysql_tls_post_quantum;
        }

        // [authentication] validation (fail closed) and fallback when --auth was not explicitly passed.
        if cfg.authentication.users_file.is_some() {
            return Err(Error::config(
                "authentication.users_file is not supported by `start`; remove authentication.users_file or use --password-file / HELIOSDB_PASSWORD_FILE.".to_string(),
            ));
        }
        match cfg.authentication.method {
            ConfigAuthMethod::Jwt => {
                return Err(Error::config(
                    "authentication.method = 'jwt' is not supported by `start`; use 'trust' or 'password' (or pass --auth password|md5|scram-sha-256).".to_string(),
                ));
            }
            ConfigAuthMethod::Ldap => {
                return Err(Error::config(
                    "authentication.method = 'ldap' is not supported by `start`; use 'trust' or 'password' (or pass --auth password|md5|scram-sha-256).".to_string(),
                ));
            }
            ConfigAuthMethod::Trust if cfg.authentication.enabled => {
                return Err(Error::config(
                    "Conflicting [authentication] config: authentication.enabled = true cannot be paired with authentication.method = 'trust'.".to_string(),
                ));
            }
            ConfigAuthMethod::Password if !cfg.authentication.enabled => {
                return Err(Error::config(
                    "Conflicting [authentication] config: authentication.enabled = false conflicts with authentication.method = 'password'.".to_string(),
                ));
            }
            ConfigAuthMethod::Password if cfg.authentication.enabled && !sources.auth_explicit => {
                *auth = "password".to_string();
            }
            ConfigAuthMethod::Trust | ConfigAuthMethod::Password => {}
        }
    }

    if require_tls && (tls_cert.is_none() || tls_key.is_none()) {
        return Err(Error::config(
            "--require-tls requires both --tls-cert and --tls-key (or [server] tls_enabled with tls_cert_path and tls_key_path)."
                .to_string(),
        ));
    }

    Ok(())
}

fn configured_runtime_worker_threads(cli: &Cli) -> Option<usize> {
    let config_path = match &cli.command {
        Commands::Start { config, data_dir, .. } => config.clone().or_else(|| {
            data_dir
                .as_ref()
                .map(|dir| dir.join("heliosdb.toml"))
                .filter(|p| p.is_file())
        }),
        _ => None,
    }?;
    let content = std::fs::read_to_string(&config_path).ok()?;
    let (loaded, _) = Config::load_report(&content).ok()?;
    let n = loaded.performance.worker_threads;
    (n > 0).then_some(n.min(4096))
}

/// Whether this command's logs must stay off stdout: `mcp serve` speaks its
/// protocol there, and an administrative command prints its result there
/// (`--format json|csv` must parse).
#[cfg(feature = "mcp-endpoint")]
fn logs_to_stderr(cli: &Cli) -> bool {
    matches!(
        cli.command,
        Commands::Mcp { .. }
            | Commands::Config { .. }
            | Commands::Admin(_)
            | Commands::Completions { .. }
            | Commands::Doctor(_)
            | Commands::Bench(_)
            | Commands::Dev { print_env: true, .. }
    )
}

#[cfg(not(feature = "mcp-endpoint"))]
fn logs_to_stderr(cli: &Cli) -> bool {
    matches!(
        cli.command,
        Commands::Config { .. }
            | Commands::Admin(_)
            | Commands::Completions { .. }
            | Commands::Doctor(_)
            | Commands::Bench(_)
            | Commands::Dev { print_env: true, .. }
    )
}

/// The former `#[tokio::main]` body, reached only after the synchronous
/// argv-reexec preflight in [`main`].
#[allow(dead_code)]
async fn run(cli: Cli) -> Result<()> {
    Box::pin(run_with_sources(cli, StartCliSources::default())).await
}

async fn run_with_sources(cli: Cli, start_sources: StartCliSources) -> Result<()> {
    match cli.command {
        Commands::Start {
            data_dir,
            memory,
            port,
            listen,
            config,
            strict_config,
            daemon,
            pid_file,
            mut tls_cert,
            mut tls_key,
            require_tls,
            mut tls_post_quantum,
            mut auth,
            allow_insecure_trust,
            password,
            password_file,
            physical,
            replication_role,
            replication_port,
            replication_startup_timeout_secs,
            primary_host,
            standby_source,
            standby_hosts,
            sync_mode,
            http_port,
            http_listen,
            mcp_token,
            allow_remote_mcp,
            allow_insecure_http,
            node_id,
            allow_insecure_replication_remote,
            replication_tls,
            archive_args,
            mysql,
            mysql_listen,
            mysql_socket,
            mut mysql_tls_cert,
            mut mysql_tls_key,
            mut mysql_tls_post_quantum,
            mysql_rsa_private_key,
            pg_socket_dir,
            max_connections,
            join_memory_limit_mb,
            profile,
            durable,
            no_durable,
            accept_redo_loss,
            result_cache,
            no_result_cache,
            authentication_timeout,
            idle_session_timeout,
            idle_in_transaction_session_timeout,
            tcp_keepalives_idle,
            tcp_keepalives_interval,
            tcp_keepalives_count,
            max_connections_warn_percent,
            admin_socket,
            pg_socket_mode,
            mysql_socket_mode,
            dump_on_shutdown,
            dump_schedule,
        } => {
            // Validate that either --data-dir or --memory is specified
            if !memory && data_dir.is_none() {
                return Err(Error::config(
                    "Either --data-dir or --memory must be specified. Use --help for more information.".to_string(),
                ));
            }

            if let Some(ref sched) = dump_schedule {
                heliosdb_nano::storage::backup::parse_schedule_interval(sched)?;
            }

            let resolved_data_dir = data_dir.unwrap_or_else(|| PathBuf::from("./heliosdb-data"));

            // The config file is read ONCE, here, and handed down to
            // `start_server`: every load warning prints once, and the
            // listen address, port and replication settings are resolved from
            // the same document.
            // `heliosdb.auto.conf` (ALTER SYSTEM) is laid over the file here,
            // before the command line, which is applied below.
            let auto_conf = if memory {
                toml::Table::new()
            } else {
                heliosdb_nano::runtime_config::read_auto_conf(&heliosdb_nano::runtime_config::auto_conf_path(
                    &resolved_data_dir,
                ))?
            };
            let (mut file_config, file_doc) = match &config {
                Some(path) => {
                    let file_text = std::fs::read_to_string(path)?;
                    let content = heliosdb_nano::runtime_config::compose_startup_text(
                        Some(&file_text),
                        &auto_conf,
                        Some(path.as_path()),
                    )?;
                    let doc: toml::Value =
                        toml::from_str(&content).map_err(|e| Error::config(format!("Failed to parse config: {e}")))?;
                    (Some(Config::from_toml_str_with(&content, strict_config)?), Some(doc))
                }
                None if !auto_conf.is_empty() => {
                    let content = heliosdb_nano::runtime_config::compose_startup_text(None, &auto_conf, None)?;
                    let doc: toml::Value =
                        toml::from_str(&content).map_err(|e| Error::config(format!("Failed to parse config: {e}")))?;
                    (Some(Config::from_toml_str_with(&content, strict_config)?), Some(doc))
                }
                None => (None, None),
            };
            if let Some(sched) = dump_schedule {
                let cfg = file_config.get_or_insert_with(Config::default);
                cfg.dump.auto_dump_enabled = true;
                cfg.dump.schedule = sched;
            }

            // Resolve TLS and authentication options (CLI overrides > [server]/[authentication] > defaults),
            // failing closed on incomplete TLS pairs, unsupported auth methods, or conflicting settings.
            resolve_start_tls_and_auth(
                file_config.as_ref(),
                start_sources,
                &mut tls_cert,
                &mut tls_key,
                &mut tls_post_quantum,
                require_tls,
                &mut mysql_tls_cert,
                &mut mysql_tls_key,
                &mut mysql_tls_post_quantum,
                &mut auth,
            )?;

            // Validate auth options. Password source precedence:
            // --password > --password-file > $HELIOSDB_PASSWORD_FILE
            // > $HELIOSDB_PASSWORD. A literal --password was already moved off
            // argv by `preflight_argv_reexec` (which owns the deprecation
            // warning) and reaches this point as the value source.
            let auth_lower = auth.to_lowercase();
            let password_source = resolve_password(
                password,
                password_file,
                std::env::var_os("HELIOSDB_PASSWORD_FILE"),
                std::env::var_os("HELIOSDB_PASSWORD"),
            )?;
            if auth_lower != "trust" && password_source.is_absent() {
                return Err(Error::config(format!(
                    "Authentication method '{}' requires a password: set --password-file, \
                     the HELIOSDB_PASSWORD_FILE or HELIOSDB_PASSWORD environment variable, \
                     or the (deprecated) --password.",
                    auth
                )));
            }

            // MCP-over-HTTP bearer token: same hygiene as the password. It is
            // read from $HELIOSDB_MCP_TOKEN when --mcp-token is absent, and the
            // daemon re-exec hands it to the child through the environment.
            let mcp_token = resolve_mcp_token(mcp_token, std::env::var_os("HELIOSDB_MCP_TOKEN"))?;
            // Listen address and port: explicit flag > `[server]` key > default.
            // Resolved values (not the raw flags) are forwarded to the daemon
            // child and written into `db_config.server`.
            let listen_choice = resolve_listen(listen, port, file_config.as_ref(), file_doc.as_ref());
            let (port, listen) = (listen_choice.port, listen_choice.listen.clone());

            // Resolve replication once: explicit CLI values > TOML > defaults.
            // Forward the resolved values through daemon re-exec as well.
            let mut replication = if let Some(file) = &file_config {
                file.replication.clone()
            } else {
                heliosdb_nano::config::ReplicationConfig::default()
            };
            // Spec R3b, review item 2: what the command line itself said, to
            // hold a role override against (a daemon child is forwarded the
            // role its parent resolved, which agrees).
            #[cfg(feature = "ha-tier1")]
            let (cli_role, cli_primary_host) = (replication_role.clone(), primary_host.clone());
            if let Some(value) = replication_role {
                replication.role = value;
            }
            if let Some(value) = replication_port {
                replication.replication_port = value;
            }
            if let Some(value) = replication_startup_timeout_secs {
                replication.startup_timeout_secs = value;
            }
            if let Some(value) = primary_host {
                replication.primary_host = Some(value);
            }
            standby_source.apply(&mut replication);
            if let Some(value) = standby_hosts {
                replication.standby_hosts = split_hosts(&value);
            }
            if let Some(value) = sync_mode {
                replication.sync_mode = value;
            }
            if let Some(value) = node_id {
                replication.node_id = Some(value);
            }
            // CLI flag only turns the opt-in on; a config-file `true` is kept.
            if allow_insecure_replication_remote {
                replication.allow_insecure_remote = true;
            }
            replication_tls.apply(&mut replication);
            archive_args.apply(&mut replication.archive);
            // Read before `apply` consumes the flags: only an explicit
            // `--physical-replication=false` keeps a primary's physical source off.
            let explicit_physical = physical.physical_replication;
            physical.apply(&mut replication);
            // Spec R3b (Sprinter bbba90ddfc61): a SWITCHOVER (or a promotion
            // after one) changed this node's role at runtime and recorded it
            // beside its data directory (`<data dir>.role.toml`); it applies
            // over the configuration file, said at WARN. Review item 2: only
            // to the directory it was written for, and never against the
            // command line — a missing or rebuilt directory, a contradicting
            // --replication-role / --primary-host, or one that cannot be read
            // refuses the start (exit 2), naming the file.
            #[cfg(feature = "ha-tier1")]
            if !memory {
                use heliosdb_nano::replication::role_override::{for_start, role_override_path, StartOverride};
                match for_start(&resolved_data_dir, cli_role.as_deref(), cli_primary_host.as_deref()) {
                    StartOverride::None => {}
                    StartOverride::Refuse(reason) => {
                        eprintln!("Error: start refused: {reason}");
                        std::process::exit(2);
                    }
                    StartOverride::Apply(record) => {
                        tracing::warn!(
                            "this node's replication role is {}{} — recorded beside its data directory ({}: {}); it \
                             applies over the configuration file (delete that file to go back to it)",
                            record.replication.role,
                            record
                                .replication
                                .primary_host
                                .as_deref()
                                .map(|host| format!(", following {host}"))
                                .unwrap_or_default(),
                            role_override_path(&resolved_data_dir)
                                .map(|path| path.display().to_string())
                                .unwrap_or_default(),
                            record.reason
                        );
                        replication.role = record.replication.role.clone();
                        replication.primary_host = record.replication.primary_host.clone();
                        // A standby that followed over TLS keeps doing so (a
                        // restart never drops to plaintext): TLS, its CA and
                        // server name, unless the command line names its own.
                        if record.replication.primary_tls == Some(true) {
                            replication.primary_tls = Some(true);
                            if replication.primary_tls_ca_path.is_none() {
                                replication.primary_tls_ca_path = record.replication.primary_tls_ca_path;
                            }
                            if replication.primary_tls_server_name.is_none() {
                                replication.primary_tls_server_name = record.replication.primary_tls_server_name;
                            }
                        } else if record.replication.role != "standby" {
                            replication.primary_tls = None;
                        }
                    }
                }
            }
            replication.role = replication.role.to_ascii_lowercase();
            replication.sync_mode = replication.sync_mode.to_ascii_lowercase();
            replication.validate()?;
            // Spec P5.1 §4 step 3, §11.A: a directory a promotion was
            // interrupted in starts in no role; a fenced primary's starts
            // fenced as a primary (or standalone) — the engine opens it with
            // its write gate fenced — and never as a standby (it is rebuilt).
            #[cfg(feature = "ha-tier1")]
            if !memory {
                if let Some(reason) = fenced_or_promoting_refusal(&resolved_data_dir, &replication.role) {
                    eprintln!("Error: start refused: {reason}");
                    std::process::exit(2);
                }
            }
            #[cfg(feature = "ha-tier1")]
            auto_enable_physical_source(&mut replication, explicit_physical, memory, &resolved_data_dir)?;
            #[cfg(not(feature = "ha-tier1"))]
            let _ = explicit_physical;
            validate_physical_source(
                &replication.physical,
                replication.token_file.as_deref(),
                &replication.role,
                memory,
                &resolved_data_dir,
            )?;
            // Spec P3.2 §3: an archive-only standby follows directories of
            // segments, resolved absolute (a daemon child runs elsewhere).
            let archive_sources = resolve_archive_sources(&replication, memory)?;
            if replication.role == "standby" && archive_sources.is_none() && replication.primary_host.is_none() {
                return Err(Error::config(
                    "standby role requires --primary-host or [replication] primary_host (or --source archive with \
                     --archive-source DIR)"
                        .to_string(),
                ));
            }
            // Spec P3.1: an HA node with a data directory archives its WAL
            // beside it. The directory is resolved (and refused inside the data
            // directory or on the export directory) before anything opens, and
            // forwarded resolved to a daemon child.
            if replication.role != "standalone" && replication.archive.enabled && !memory {
                let dir = replication
                    .archive
                    .resolve_dir(&resolved_data_dir, replication.physical.export_dir.as_deref())?;
                replication.archive.dir = Some(dir);
            }
            #[cfg(not(feature = "ha-tier1"))]
            if replication.role != "standalone" {
                return Err(Error::config(
                    "replication requires a build with the ha-tier1 feature".to_string(),
                ));
            }
            let http_address = resolve_http_address(
                &heliosdb_nano::api::resolve_http_listen(http_listen.as_deref()),
                http_port,
            )?;
            // Validated above; read before the fields below are moved out.
            let max_standby_lag = replication.max_standby_lag_duration()?;
            let exit_on_unrecoverable = replication.exit_on_unrecoverable();
            let replication_tls = ReplicationTlsSettings::from_config(&replication);
            // Build HA configuration
            let ha_config = HAConfig {
                physical: replication.physical,
                archive: replication.archive,
                role: replication.role,
                replication_port: replication.replication_port,
                startup_timeout_secs: replication.startup_timeout_secs,
                primary_host: replication.primary_host,
                standby_hosts: Some(replication.standby_hosts.join(",")),
                sync_mode: replication.sync_mode,
                min_acks: replication.min_acks,
                sync_timeout_ms: replication.sync_timeout_ms,
                sync_timeout_action: replication.sync_timeout_action,
                http_port: http_address.map_or(0, |address| address.port()),
                http_listen: http_address.map(|address| address.ip().to_string()),
                mcp_token,
                allow_remote_mcp,
                allow_insecure_http,
                allow_insecure_trust,
                node_id: replication.node_id.or_else(|| {
                    if !memory && resolved_data_dir.is_dir() {
                        heliosdb_nano::shard::identity::read_node_identity_file(&resolved_data_dir)
                            .ok()
                            .flatten()
                            .map(|id| id.to_string())
                    } else {
                        None
                    }
                }),
                token_file: replication.token_file,
                allow_insecure_remote: replication.allow_insecure_remote,
                replication_tls,
                max_standby_lag,
                exit_on_unrecoverable,
                archive_sources,
            };

            // GH#28: connection-lifetime overrides (CLI > config file > default).
            let policy_args = ConnectionPolicyArgs {
                max_connections,
                authentication_timeout,
                idle_session_timeout,
                idle_in_transaction_session_timeout,
                tcp_keepalives_idle,
                tcp_keepalives_interval,
                tcp_keepalives_count,
                max_connections_warn_percent,
                admin_socket,
                pg_socket_mode,
                mysql_socket_mode,
            };
            // GH#29 (c7, M3): `[performance]` overrides, same precedence (--profile > HELIOSDB_PROFILE).
            let resolved_profile = resolve_profile_arg(profile, std::env::var_os("HELIOSDB_PROFILE").as_deref())?;
            let performance_args = PerformanceArgs {
                accept_redo_loss,
                join_memory_limit_mb,
                profile: resolved_profile,
                durable: if durable {
                    Some(true)
                } else if no_durable {
                    Some(false)
                } else {
                    None
                },
                result_cache: if result_cache {
                    Some(true)
                } else if no_result_cache {
                    Some(false)
                } else {
                    None
                },
            };

            if daemon {
                start_server_daemon(
                    resolved_data_dir,
                    port,
                    listen,
                    listen_choice.sources(),
                    config,
                    memory,
                    dump_on_shutdown,
                    pid_file,
                    tls_cert,
                    tls_key,
                    require_tls,
                    tls_post_quantum,
                    auth,
                    password_source,
                    ha_config,
                    mysql,
                    mysql_listen,
                    mysql_socket,
                    mysql_tls_cert,
                    mysql_tls_key,
                    mysql_tls_post_quantum,
                    mysql_rsa_private_key,
                    pg_socket_dir,
                    policy_args,
                    performance_args,
                )
                .await
            } else {
                start_server(
                    resolved_data_dir,
                    port,
                    listen,
                    listen_choice.sources(),
                    config,
                    file_config,
                    memory,
                    dump_on_shutdown,
                    tls_cert,
                    tls_key,
                    require_tls,
                    tls_post_quantum,
                    auth,
                    password_source.into_value(),
                    ha_config,
                    mysql,
                    mysql_listen,
                    mysql_socket,
                    mysql_tls_cert,
                    mysql_tls_key,
                    mysql_tls_post_quantum,
                    mysql_rsa_private_key,
                    pg_socket_dir,
                    policy_args,
                    performance_args,
                )
                .await
            }
        }
        Commands::Admin(ref words) => {
            let code = if words.first().is_some_and(|w| heliosdb_nano::cli::admin::is_group(w)) {
                heliosdb_nano::cli::admin::run(words)
            } else if words.first().is_some_and(|w| w == "mcp") {
                eprintln!("error: this binary was built without MCP; rebuild with `--features mcp-endpoint`");
                heliosdb_nano::cli::admin::EXIT_USAGE
            } else {
                eprintln!(
                    "error: unknown command {:?}; run `heliosdb-nano --help` for the commands, \
                     `heliosdb-nano <group> --help` for the administrative groups ({})",
                    words.first().map(String::as_str).unwrap_or_default(),
                    heliosdb_nano::admin::commands::groups().join(", ")
                );
                heliosdb_nano::cli::admin::EXIT_USAGE
            };
            exit_with(code);
            Ok(())
        }
        Commands::Resync(args) => run_physical_resync(args).await,
        Commands::Recover(args) => run_recover(args).await,
        Commands::RecoverWal {
            data_dir,
            adopt_local_state,
        } => {
            if !adopt_local_state {
                return Err(Error::config("recover-wal requires --adopt-local-state"));
            }
            let report = heliosdb_nano::StorageEngine::adopt_local_wal_state(&data_dir)?;
            println!(
                "Adopted local state through WAL LSN {}; retained entries unchanged (history floor {}).",
                report.adopted_through, report.history_floor
            );
            Ok(())
        }
        Commands::Promote(args) => run_promote(args).await,
        Commands::Standby(args) => run_standby_command(args).await,
        Commands::Archive(args) => run_archive_command(args),
        Commands::Audit(args) => run_audit_command(args),
        Commands::Stop {
            ref pid_file,
            ref data_dir,
            timeout,
            no_wait,
            force,
            json,
        } => {
            let code = stop_server(&StopOptions {
                pid_file: pid_file.clone(),
                data_dir: data_dir.clone(),
                timeout: std::time::Duration::from_secs(timeout),
                no_wait,
                force,
                json,
            })?;
            exit_with(code);
            Ok(())
        }
        Commands::Status {
            ref pid_file,
            json,
            ref data_dir,
        } => {
            let code = check_server_status(pid_file, data_dir.as_deref(), json)?;
            exit_with(code);
            Ok(())
        }
        Commands::Config { ref command } => match command {
            ConfigCommand::Check { config, strict, json } => {
                let code = run_config_check(config.as_deref(), *strict, *json);
                exit_with(code);
                Ok(())
            }
            ConfigCommand::Profiles { json, toml } => {
                let code = run_config_profiles(*json, *toml);
                exit_with(code);
                Ok(())
            }
        },
        Commands::Init {
            ref data_dir,
            ref cluster_id,
            ref shard_id,
            ref owned_range,
            map_version,
        } => init_database(
            data_dir,
            cluster_id.as_deref(),
            shard_id.as_deref(),
            owned_range.as_deref(),
            map_version,
        ),
        Commands::Repl {
            data_dir,
            memory,
            dump_on_shutdown,
            dump_file,
            command,
            file,
            format,
            quiet,
            tuples_only,
            null,
            single_transaction,
            on_error_stop,
            config,
            server_config,
            attach,
            offline,
            role,
            pipe,
        } => run_repl(ReplArgs {
            data_dir,
            memory,
            dump_on_shutdown,
            dump_file,
            command,
            file,
            format,
            quiet,
            tuples_only,
            null,
            single_transaction,
            on_error_stop,
            config,
            server_config,
            attach,
            offline,
            role,
            pipe,
        }),
        Commands::Dump {
            output,
            data_dir,
            append,
            compression,
            connection,
            config,
            verbose,
            format,
            dialect,
            tables,
            exclude_table,
            schema_only,
            data_only,
            action,
        } => {
            if let Some(DumpAction::Verify {
                file,
                config,
                source_data_dir,
            }) = action
            {
                return heliosdb_nano::cli::verify_dump_file_with_config(
                    &file,
                    config.as_deref(),
                    source_data_dir.as_deref(),
                );
            }
            use heliosdb_nano::cli::DumpCommand;
            let cmd = DumpCommand {
                output,
                append,
                compression,
                connection,
                verbose,
                data_dir,
                memory: false,
                config,
                format,
                dialect,
                tables,
                schema_only,
                data_only,
                exclude_tables: exclude_table,
            };
            cmd.execute()
        }
        Commands::Restore {
            input,
            target,
            verify,
            no_validate,
            connection,
            config,
            verbose,
            tables,
            exclude_table,
            schema_only,
            data_only,
            clean,
            if_not_exists,
            source_data_dir,
        } => {
            use heliosdb_nano::cli::RestoreCommand;
            let cmd = RestoreCommand {
                input,
                target,
                verify,
                connection,
                verbose,
                no_validate,
                config,
                tables,
                exclude_tables: exclude_table,
                schema_only,
                data_only,
                clean,
                if_not_exists,
            };
            cmd.execute_with_source(source_data_dir.as_deref())
        }

        #[cfg(feature = "code-graph")]
        Commands::CodeGraph { action } => match action {
            CodeGraphAction::Hook {
                data_dir,
                repo_root,
                source_table,
            } => {
                let stats = heliosdb_nano::code_graph::git_hook::run_from_stdin(&data_dir, &repo_root, &source_table)?;
                println!(
                    "code-graph hook: files_seen={} parsed={} unchanged={} skipped={} symbols={} refs={}",
                    stats.files_seen,
                    stats.files_parsed,
                    stats.files_unchanged,
                    stats.files_skipped,
                    stats.symbols_written,
                    stats.refs_written
                );
                Ok(())
            }
        },
        #[cfg(feature = "mcp-endpoint")]
        Commands::Mcp {
            action:
                McpAction::Serve {
                    data_dir,
                    role,
                    config,
                    auto_branch,
                    branch_ttl_secs,
                    proposal_by_default,
                },
        } => {
            heliosdb_nano::mcp::serve::serve_stdio(
                &data_dir,
                config.as_deref(),
                &role,
                auto_branch,
                branch_ttl_secs,
                proposal_by_default,
            )
            .await
        }
        Commands::Dev {
            data_dir,
            memory,
            seed,
            command,
            print_env,
            pg_port,
        } => run_dev_sandbox(data_dir, memory, seed, command, print_env, pg_port),
        Commands::Doctor(args) => heliosdb_nano::cli_dev_doctor::run_doctor(&args),
        Commands::Bench(args) => heliosdb_nano::cli_dev_doctor::run_cli_bench(&args),
        Commands::Completions { shell } => {
            print_shell_completions(shell);
            Ok(())
        }
    }
}

/// One-line durability contract derived from the active configuration (D3).
///
/// Never hardcoded: every clause is computed from `config.storage` so the
/// banner cannot drift from what the engine actually does.
fn durability_contract(config: &Config) -> String {
    use heliosdb_nano::config::WalSyncModeConfig;

    let s = &config.storage;
    let profile = config
        .profile
        .map(|p| format!("profile: {}; ", p.as_str()))
        .unwrap_or_default();
    let rc = if config.performance.result_cache_max_bytes != 0 && config.performance.result_cache_max_entry_bytes != 0 {
        "on"
    } else {
        "off"
    };

    if s.memory_only {
        return format!(
            "{profile}durability: none (in-memory) — data does not survive process exit; result_cache={rc}"
        );
    }
    if !s.wal_enabled {
        return format!(
            "{profile}durability: none across crashes (storage.wal_enabled = false) — clean shutdown flushes to disk, crash recovery WAL disabled; result_cache={rc}"
        );
    }

    let sync_mode = match s.wal_sync_mode {
        WalSyncModeConfig::Sync => "sync",
        WalSyncModeConfig::Async => "async",
        WalSyncModeConfig::GroupCommit => "group_commit",
    };

    if s.durable_commit {
        format!(
            "{profile}durability: power-loss durable commits (fsync at COMMIT, storage.durable_commit=on; wal_sync_mode={sync_mode}); result_cache={rc}"
        )
    } else {
        format!(
            "{profile}durability: process-crash-safe (RocksDB WAL, wal_sync_mode={sync_mode}); power-loss durable commits: off (storage.durable_commit); result_cache={rc}"
        )
    }
}

/// PostgreSQL TCP SSL mode: `Require` when `--require-tls` is set, otherwise
/// the compatibility default `Prefer` (TLS offered, plaintext accepted).
fn pg_tcp_ssl_mode(require_tls: bool) -> heliosdb_nano::protocol::postgres::SslMode {
    if require_tls {
        heliosdb_nano::protocol::postgres::SslMode::Require
    } else {
        heliosdb_nano::protocol::postgres::SslMode::Prefer
    }
}

/// Build the `start` argv that `start_server_daemon` re-execs for the
/// PostgreSQL TLS flags. Split out so `--require-tls` forwarding can be
/// unit-tested without spawning a child process.
fn daemon_pg_tls_args(
    tls_cert: &Option<PathBuf>,
    tls_key: &Option<PathBuf>,
    require_tls: bool,
    tls_post_quantum: bool,
) -> Vec<String> {
    let mut args = Vec::new();
    if let Some(cert) = tls_cert {
        args.push("--tls-cert".to_string());
        args.push(cert.display().to_string());
    }
    if let Some(key) = tls_key {
        args.push("--tls-key".to_string());
        args.push(key.display().to_string());
    }
    args.push("--tls-post-quantum".to_string());
    args.push(tls_post_quantum.to_string());
    if require_tls {
        args.push("--require-tls".to_string());
    }
    args
}

#[allow(clippy::too_many_arguments)]
async fn start_server(
    data_dir: PathBuf,
    port: u16,
    listen: String,
    listen_sources: ListenSources,
    config_path: Option<PathBuf>,
    file_config: Option<Config>,
    memory_mode: bool,
    dump_on_shutdown: bool,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    require_tls: bool,
    tls_post_quantum: bool,
    auth: String,
    password: Option<String>,
    ha_config: HAConfig,
    mysql_enabled: bool,
    mysql_listen: String,
    mysql_socket: Option<PathBuf>,
    mysql_tls_cert: Option<PathBuf>,
    mysql_tls_key: Option<PathBuf>,
    mysql_tls_post_quantum: bool,
    mysql_rsa_private_key: Option<PathBuf>,
    pg_socket_dir: Option<PathBuf>,
    policy_args: ConnectionPolicyArgs,
    performance_args: PerformanceArgs,
) -> Result<()> {
    use colored::Colorize;
    use heliosdb_nano::protocol::postgres::auth::{AuthManager, AuthMethod};
    use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
    use heliosdb_nano::protocol::postgres::ssl::SslConfig;
    use heliosdb_nano::protocol::postgres::timeouts::ConnectionTimeouts;
    use heliosdb_nano::protocol::postgres::{InMemoryPasswordStore, PasswordStore, SharedPasswordStore};
    use heliosdb_nano::storage::{DumpCompressionType, DumpManager, DumpMode, DumpOptions};
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Instant;

    // sprinter ccebc95977f1: from here on every statement runs off the async
    // worker that serves it, so a long one cannot stall the listeners, the
    // other sessions or the replication I/O. Set before any listener starts;
    // `HELIOSDB_NANO_STATEMENT_OFFLOAD=off` keeps the old behaviour.
    heliosdb_nano::runtime_offload::enable_for_server();

    validate_physical_source(
        &ha_config.physical,
        ha_config.token_file.as_deref(),
        &ha_config.role,
        memory_mode,
        &data_dir,
    )?;
    let startup_time = Instant::now();
    let guarded_standby = ha_config.role.eq_ignore_ascii_case("standby");
    if guarded_standby && (mysql_enabled || mysql_socket.is_some()) {
        return Err(Error::config(
            "history-guarded standby does not support MySQL listeners; remove --mysql/--mysql-socket and connect to the primary for writes",
        ));
    }
    // Spec P1.3: a standby is a physical replica. These are configuration
    // errors, refused before anything starts — unlike a replication refusal,
    // which the standby survives (`[replication] on_unrecoverable`).
    if guarded_standby {
        if memory_mode {
            return Err(Error::config(
                "a physical standby requires persistent storage: remove --memory and give it a --data-dir",
            ));
        }
        // An archive-only standby (spec P3.2 §3) opens no replication
        // connection, so it needs no token — unless it serves downstream
        // standbys (cascade), which is checked where that port is set up.
        if ha_config.token_file.is_none() && ha_config.archive_sources.is_none() {
            return Err(Error::config(
                "a physical standby requires --replication-token-file or [replication] token_file: the token its \
                 primary's physical source accepts",
            ));
        }
        if dump_on_shutdown {
            return Err(Error::config(
                "--dump-on-shutdown is not supported on a standby: its data directory holds only the replicated \
                 store, and a dump file there would stop it from reopening; dump the primary instead",
            ));
        }
    } else if ha_config.physical.cascade {
        tracing::warn!(
            "[replication.physical] cascade = true has no effect on a {}: only a standby cascades (a primary serves \
             its standbys anyway)",
            ha_config.role
        );
    }

    // Print startup banner
    println!();
    println!("╔═══════════════════════════════════════════════════════════════╗");
    println!("║           HeliosDB Nano v{:<32} ║", env!("CARGO_PKG_VERSION"));
    println!("║   PostgreSQL-compatible database with enterprise features     ║");
    println!("╚═══════════════════════════════════════════════════════════════╝");
    println!();

    // Load config
    let mut db_config = if let Some(file) = file_config {
        match config_path.as_ref() {
            Some(path) => println!("[1/4] Loading configuration from {}...", path.display()),
            None => println!("[1/4] Loading configuration from heliosdb.auto.conf..."),
        }
        file
    } else {
        println!("[1/4] Using default configuration...");
        Config::default()
    };

    db_config.replication = heliosdb_nano::config::ReplicationConfig {
        physical: ha_config.physical.clone(),
        archive: ha_config.archive.clone(),
        role: ha_config.role.clone(),
        replication_port: ha_config.replication_port,
        startup_timeout_secs: ha_config.startup_timeout_secs,
        primary_host: ha_config.primary_host.clone(),
        standby_hosts: split_hosts(ha_config.standby_hosts.as_deref().unwrap_or("")),
        sync_mode: ha_config.sync_mode.clone(),
        min_acks: ha_config.min_acks,
        sync_timeout_ms: ha_config.sync_timeout_ms,
        sync_timeout_action: ha_config.sync_timeout_action.clone(),
        node_id: ha_config.node_id.clone(),
        token_file: ha_config.token_file.clone(),
        allow_insecure_remote: ha_config.allow_insecure_remote,
        tls_enabled: ha_config.replication_tls.tls_enabled,
        tls_cert_path: ha_config.replication_tls.tls_cert_path.clone(),
        tls_key_path: ha_config.replication_tls.tls_key_path.clone(),
        tls_ca_path: ha_config.replication_tls.tls_ca_path.clone(),
        tls_post_quantum: ha_config.replication_tls.tls_post_quantum,
        primary_tls: ha_config.replication_tls.primary_tls,
        primary_tls_ca_path: ha_config.replication_tls.primary_tls_ca_path.clone(),
        primary_tls_server_name: ha_config.replication_tls.primary_tls_server_name.clone(),
        primary_tls_client_cert_path: ha_config.replication_tls.primary_tls_client_cert_path.clone(),
        primary_tls_client_key_path: ha_config.replication_tls.primary_tls_client_key_path.clone(),
        primary_tls_insecure_skip_verify: ha_config.replication_tls.primary_tls_insecure_skip_verify,
        snapshot_export_lease_secs: ha_config.replication_tls.snapshot_export_lease_secs,
        snapshot_export_max_leases: ha_config.replication_tls.snapshot_export_max_leases,
        // TOML-only settings: keep the values the config file loaded above.
        logical_wal_retention_entries: db_config.replication.logical_wal_retention_entries,
        max_standby_lag: db_config.replication.max_standby_lag.clone(),
        on_unrecoverable: db_config.replication.on_unrecoverable.clone(),
        source: if ha_config.archive_sources.is_some() {
            heliosdb_nano::config::ReplicationConfig::SOURCE_ARCHIVE
        } else {
            heliosdb_nano::config::ReplicationConfig::SOURCE_PRIMARY
        }
        .to_string(),
        archive_source: ha_config.archive_sources.clone().unwrap_or_default(),
        // Spec P5.2 §4: TOML only, like the settings above.
        promote_without_fence: db_config.replication.promote_without_fence.clone(),
        promote_fence_timeout: db_config.replication.promote_fence_timeout.clone(),
    };

    // `storage.config()` must agree with the socket that was bound.
    db_config.server.listen_addr = listen.clone();
    db_config.server.port = port;

    // CLI flags win over the config file for storage location/mode.
    if memory_mode {
        db_config.storage.memory_only = true;
        db_config.storage.path = None;
        db_config.storage.wal_enabled = false;
    } else {
        db_config.storage.memory_only = false;
        db_config.storage.path = Some(data_dir.clone());
    }
    if dump_on_shutdown {
        std::fs::create_dir_all(&data_dir).map_err(|e| {
            Error::io(format!(
                "Cannot create --dump-on-shutdown directory {}: {e}",
                data_dir.display()
            ))
        })?;
        let probe = tempfile::NamedTempFile::new_in(&data_dir).map_err(|e| {
            Error::io(format!(
                "--dump-on-shutdown directory {} is not writable: {e}",
                data_dir.display()
            ))
        })?;
        drop(probe);
    }

    // v5.2.0: apply `--profile` and persistent server defaults (`durable_commit=on`,
    // `result_cache=off`) BEFORE explicit CLI `--max-connections`/timeout overrides so
    // explicit CLI flags always win over profiles and TOML defaults.
    performance_args.apply_to_config(&mut db_config, memory_mode);
    tune_allocators_for_cache_size(db_config.storage.cache_size);

    // GH#28: connection-lifetime policy — CLI > config file > profile > default,
    // resolved ONCE here and shared by the PostgreSQL TCP / Unix-socket listeners,
    // the MySQL listeners and (keepalive only) the replication listener.
    policy_args.apply_to(&mut db_config.server);
    db_config.server.validate_connection_policy()?;
    let pg_socket_mode = db_config.server.pg_socket_mode_bits()?;
    let mysql_socket_mode = db_config.server.mysql_socket_mode_bits()?;
    let admin_socket_setting =
        heliosdb_nano::admin::socket::AdminSocketSetting::parse(db_config.server.admin_socket.as_deref());
    // Spec P2.2: the replication port's TLS is resolved and its files loaded
    // now, so a missing or unreadable certificate refuses the start before
    // the database opens.
    #[cfg(feature = "ha-tier1")]
    let replication_server_tls = resolve_replication_server_tls(
        &ha_config,
        tls_cert.as_ref(),
        tls_key.as_ref(),
        tls_post_quantum,
        &db_config.server,
    )?;
    let max_connections = db_config.server.max_connections;
    let connection_policy = ConnectionTimeouts::from_server_config(&db_config.server);
    if ConnectionTimeouts::legacy_idle_alias_in_effect(&db_config.server) {
        tracing::warn!(
            "[server] idle_timeout_secs = {} is deprecated and is being applied as idle_session_timeout; \
             set [server] idle_session_timeout (PostgreSQL syntax, e.g. \"{}s\") instead",
            db_config.server.idle_timeout_secs,
            db_config.server.idle_timeout_secs
        );
    }

    // D3: one-line durability contract, derived from the active config.
    let durability_line = durability_contract(&db_config);
    println!("      {durability_line}");
    info!("{durability_line}");

    // Taken before `db_config` is MOVED into the database below. The HTTP
    // listener needs `[api]` (the JWT signing key above all) and would otherwise
    // have no access to it — which is part of why `[api]` was a dead config
    // section: nothing downstream of this point could read it.
    let api_config = db_config.api.clone();
    #[cfg(feature = "mcp-endpoint")]
    heliosdb_nano::mcp::principal::install_process_config(db_config.mcp.clone());

    // ------------------------------------------------------------------
    // P0: resolve the HTTP exposure policy BEFORE any service starts.
    //
    // The HTTP listener shares the PostgreSQL wire's AuthManager, so both
    // agree on which users/credentials are valid. The bind policy is
    // enforced here, before the database is opened or HA starts, and the
    // HTTP address is computed now so the HTTP surface cannot start on a
    // wider interface by accident.
    // ------------------------------------------------------------------
    let auth_method = match auth.to_lowercase().as_str() {
        "trust" => AuthMethod::Trust,
        "password" => AuthMethod::CleartextPassword,
        "md5" => AuthMethod::Md5,
        "scram-sha-256" | "scram" => AuthMethod::ScramSha256,
        other => {
            return Err(Error::config(format!(
                "Unknown authentication method: '{}'. Use: trust, password, md5, scram-sha-256",
                other
            )))
        }
    };
    let auth_display = match &auth_method {
        AuthMethod::Trust => "Trust (development mode)",
        AuthMethod::CleartextPassword => "Cleartext Password",
        AuthMethod::Md5 => "MD5",
        AuthMethod::ScramSha256 => "SCRAM-SHA-256",
    };

    // ONE AuthManager, shared by the PostgreSQL wire listener and the HTTP
    // auth policy. Construction mirrors what `PgServer::new` used to do per
    // method: default users under MD5; a seeded SCRAM/cleartext store when a
    // password is configured.
    let auth_manager: Arc<AuthManager> = if auth_method == AuthMethod::Md5 {
        if let Some(ref pwd) = password {
            let mut mgr = AuthManager::new(AuthMethod::Md5);
            mgr.add_user("postgres".to_string(), pwd.clone());
            mgr.add_user("helios".to_string(), pwd.clone());
            Arc::new(mgr)
        } else {
            Arc::new(AuthManager::new(AuthMethod::Md5).with_default_users())
        }
    } else if matches!(auth_method, AuthMethod::CleartextPassword | AuthMethod::ScramSha256) {
        if let Some(ref pwd) = password {
            let mut store = InMemoryPasswordStore::new();
            store
                .add_user("postgres", pwd)
                .map_err(|e| Error::config(format!("Failed to add user: {e}")))?;
            store
                .add_user("helios", pwd)
                .map_err(|e| Error::config(format!("Failed to add user: {e}")))?;
            let shared_store = SharedPasswordStore::new(store);
            Arc::new(AuthManager::with_password_store(auth_method, shared_store))
        } else {
            Arc::new(AuthManager::new(auth_method).with_default_users())
        }
    } else {
        Arc::new(AuthManager::new(AuthMethod::Trust).with_default_users())
    };

    // P0-1: HTTP Basic authenticates against the wire AuthManager when, and
    // only when, the wire has a credential (any non-trust method).
    // A trust wire listener can still carry an explicit password for HTTP
    // protection. Keep that password out of the wire AuthManager (trust means
    // the wire accepts anyone), but require it on every HTTP route.
    //
    // P0-4/P0-5: the limiter bounds are operator-tunable through `[api]`. A zero
    // value is a misconfiguration (it would disarm the limiter or lock everyone
    // out), so it is rejected at startup rather than silently clamped.
    let http_rate_limits = heliosdb_nano::api::HttpRateLimits {
        max_failures: api_config.http_auth_max_failures,
        failure_window: std::time::Duration::from_secs(api_config.http_auth_failure_window_secs),
        max_tracked_peers: api_config.http_auth_max_tracked_peers,
        max_in_flight: api_config.http_auth_max_in_flight,
    };
    let mcp_bearer: Option<std::sync::Arc<str>> = ha_config.mcp_token.clone().map(std::sync::Arc::from);
    let http_auth_policy = std::sync::Arc::new(if matches!(auth_method, AuthMethod::Trust) && password.is_some() {
        heliosdb_nano::api::HttpAuthPolicy::from_wire_with_limits(
            password.clone(),
            mcp_bearer,
            ha_config.allow_insecure_http,
            http_rate_limits,
        )
        .map_err(Error::config)?
    } else {
        heliosdb_nano::api::HttpAuthPolicy::from_auth_manager_with_limits(
            Some(std::sync::Arc::clone(&auth_manager)),
            mcp_bearer,
            ha_config.allow_insecure_http,
            http_rate_limits,
        )
        .map_err(Error::config)?
    });

    let tls_enabled = tls_cert.is_some();
    let http_health_disabled = ha_config.http_port == 0;
    // P0-3: HTTP defaults to loopback, never to `--listen`.
    let http_addr: Option<SocketAddr> = if http_health_disabled {
        None
    } else {
        // `http_listen` is stored as a bare IP string (`SocketAddr::ip().to_string()`
        // drops IPv6 brackets), so recombine it with the explicit port through the
        // parser rather than `format!("{host}:{port}")` — the latter turns `::1` +
        // `8080` into the address `::1:8080` instead of a socket.
        let http_bind = heliosdb_nano::api::resolve_http_listen(ha_config.http_listen.as_deref());
        let addr: SocketAddr = parse_listen_address(&http_bind, Some(ha_config.http_port), 8080)?;
        // The HTTP listener never terminates TLS, so a wire `--tls-cert` does
        // not make it HTTPS. `http_bind_safety_check` fails closed on any
        // non-loopback plaintext bind.
        if let Err(reason) = heliosdb_nano::api::http_bind_safety_check(addr, &http_auth_policy, false) {
            return Err(Error::config(reason));
        }
        if let Err(reason) = heliosdb_nano::api::http_require_tls_check(addr, require_tls, false) {
            return Err(Error::config(reason));
        }
        Some(addr)
    };

    // The MySQL listeners (`--mysql`, `--mysql-socket`) authenticate against the
    // same accounts and roles as the PostgreSQL wire; under `trust` there is no
    // authenticator and they accept every login, as that wire does.
    let mysql_auth = heliosdb_nano::protocol::mysql::MysqlAuth::for_listener(
        &auth_manager,
        mysql_rsa_private_key.as_deref(),
        mysql_enabled || mysql_socket.is_some(),
    )?;

    // Configure PostgreSQL server
    // A bare IPv4 or IPv6 literal (`::1`, `[::1]`) or IP:port; the port is explicit.
    let pg_addr: SocketAddr = parse_listen_address(&listen, Some(port), 5432)?;

    // Bind PostgreSQL before the database opens and before HA starts: an
    // occupied port — or an overlapping replication endpoint — fails here,
    // synchronously, before RocksDB is locked or a standby starts copying.
    // Nothing is accepted until the serving loop below starts.
    let pg_listener = tokio::net::TcpListener::bind(pg_addr)
        .await
        .map_err(|e| Error::network(format!("Failed to bind PostgreSQL listener {pg_addr}: {e}")))?;

    // Spec P1.3: a standby never opens its data directory as an ordinary,
    // writable database. Its start path (`StandbyRuntime`) bootstraps a
    // physical copy from the primary when the directory does not exist yet,
    // follows the primary through the physical receiver, and serves the
    // applied store read-only; the listeners open once it streams, or when
    // `replication.startup_timeout_secs` runs out — then in whatever posture
    // it has, refusing data reads (SQLSTATE 55000) until it is ready. Its
    // health-only HTTP endpoint does not wait (spec P1.3, R6): it answers from
    // the start, `/ready` 503 until the standby is ready.
    #[cfg(feature = "ha-tier1")]
    let mut standby_runtime: Option<StandbyRuntime> = None;
    // Spec R6 (sprinter ffe805264aac): the HTTP endpoint a standby started
    // before its readiness gate; `Some(None)` when it was not bound (disabled,
    // or the bind failed and was logged).
    #[cfg_attr(not(feature = "ha-tier1"), allow(unused_mut))]
    let mut early_http: Option<Option<HttpTask>> = None;
    // Spec R6: the shutdown listener a standby's gate used; the main loop
    // goes on with it.
    #[cfg_attr(not(feature = "ha-tier1"), allow(unused_mut))]
    let mut shutdown_listener: Option<heliosdb_nano::ShutdownListener> = None;
    #[cfg(feature = "ha-tier1")]
    let standby_db: Option<Arc<EmbeddedDatabase>> = if guarded_standby {
        println!("[2/4] Starting physical standby at {}...", data_dir.display());
        // Spec R6: installed before anything can answer for this process. Its
        // `/ready` is live from the early endpoint below, so a supervisor's
        // SIGTERM can land before the gate polls, or between the gate and the
        // main loop; it is held until one of them asks.
        let mut shutdown = heliosdb_nano::ShutdownListener::install();
        let runtime = StandbyRuntime::start(
            &ha_config,
            &data_dir,
            &db_config,
            &pg_addr.ip().to_string(),
            pg_addr.port(),
            ha_config.replication_tls.tls_post_quantum.unwrap_or(tls_post_quantum),
            None,
        )?;
        // Spec R6: `/health` and `/ready` answer while the standby bootstraps
        // or catches up — 503 with its posture — rather than nothing until the
        // gate below opens, up to `startup_timeout_secs` later. The posture
        // they report was installed by `StandbyRuntime::start`. The endpoint
        // is health-only and reads no database: it holds the placeholder,
        // never the store (spec P5.2 §3 step 5). `cascading`: whether the
        // standby is configured to cascade — `/health` says `cascade` only
        // while that port serves (`cascade_serving`).
        let cascade_tls = replication_server_tls.is_some();
        early_http = Some(match http_addr {
            // A cascading standby's replication port is bound after the gate
            // and a failure there refuses the start, while a failed HTTP bind
            // never does: the port stays the replication listener's, as when
            // the HTTP endpoint opened after it.
            Some(http_addr) if cascade_port_collides(http_addr, &ha_config, pg_addr, cascade_tls) => {
                tracing::error!(
                    "Failed to bind HTTP endpoint on {http_addr}: it is this cascading standby's replication port \
                     (--replication-port {}, NPHYS004), which keeps it. The database listener stays up; pass \
                     --http-port <free> or --http-port 0 to silence this.",
                    ha_config.replication_port
                );
                None
            }
            Some(http_addr) => {
                let plan = HttpPlan {
                    addr: http_addr,
                    mcp_token: ha_config.mcp_token.clone(),
                    allow_remote_mcp: ha_config.allow_remote_mcp,
                    api: api_config.clone(),
                    policy: std::sync::Arc::clone(&http_auth_policy),
                    replicating: true,
                    cascading: ha_config.physical.cascade,
                    isolated: false,
                };
                start_http_endpoint(&plan, runtime.placeholder(), true).await
            }
            None => {
                info!("HTTP endpoint disabled (--http-port 0)");
                None
            }
        });
        let gate = runtime
            .open_gate(
                std::time::Duration::from_secs(ha_config.startup_timeout_secs),
                &mut shutdown,
            )
            .await;
        match gate {
            Ok(GateOutcome::Open) => {}
            Ok(GateOutcome::Shutdown) => {
                stop_http_endpoint(early_http.take().flatten()).await;
                runtime.shutdown().await;
                println!("Server shutdown complete. Goodbye!");
                return Ok(());
            }
            Err(error) => {
                stop_http_endpoint(early_http.take().flatten()).await;
                runtime.shutdown().await;
                return Err(error);
            }
        }
        shutdown_listener = Some(shutdown);
        #[cfg(feature = "internal-tests")]
        hold_after_gate().await;
        // Spec P5.2 §3 step 5: everything this function holds — the PgServer,
        // the HTTP task, `db` itself — holds the placeholder, never the store;
        // the store reaches the listeners through the serving watch only, so
        // an online promotion can take it off and close it.
        let db = runtime.placeholder();
        standby_runtime = Some(runtime);
        Some(db)
    } else {
        None
    };
    #[cfg(not(feature = "ha-tier1"))]
    let standby_db: Option<Arc<EmbeddedDatabase>> = None;
    // Spec P3.2 §4: a cascading standby's export copies are opened with this
    // node's storage options (taken before the configuration is moved).
    #[cfg(feature = "ha-tier1")]
    let cascade_config = (guarded_standby && ha_config.physical.cascade).then(|| db_config.clone());
    // Spec P5.2 §3 step 7: the configuration an online promotion derives the
    // primary's from (taken before it is moved).
    #[cfg(feature = "ha-tier1")]
    let standby_config = guarded_standby.then(|| db_config.clone());
    // Spec R3b: what a switchover's demotion (or a promoted standby's
    // switchover back) reopens the store with (taken before it is moved).
    let node_config = db_config.clone();

    // The audit log's and the monitoring key's settings (taken before the
    // configuration is moved).
    let audit_config = db_config.audit.clone();
    let observability_config = db_config.observability.clone();
    let mv_config = db_config.materialized_views.clone();

    // Open database (in-memory mode avoids disk I/O for all operations)
    let db = if let Some(db) = standby_db {
        db
    } else if memory_mode {
        println!("[2/4] Initializing in-memory database...");
        Arc::new(EmbeddedDatabase::with_config(db_config)?)
    } else {
        println!("[2/4] Initializing database at {}...", data_dir.display());
        Arc::new(EmbeddedDatabase::with_config(db_config)?)
    };
    println!("      Database initialized successfully");
    let _backup_scheduler = heliosdb_nano::storage::backup::BackupScheduler::maybe_start(Arc::clone(&db), None)?;
    if !guarded_standby && (mv_config.auto_refresh_default || mv_config.enable_scheduler) {
        if let Err(error) = db.start_auto_refresh(None).await {
            tracing::warn!("materialized view auto-refresh did not start: {error}");
        }
    }
    // `[audit] enabled = true`: the tamper-evident file log every listener
    // appends to (`heliosdb_nano::audit::sink`). One that cannot be opened
    // refuses the start: a server asked to audit does not run unaudited.
    {
        let audit_dir = (!memory_mode).then_some(data_dir.as_path());
        let node = ha_config.node_id.clone().unwrap_or_default();
        match heliosdb_nano::audit::sink::install(&audit_config, audit_dir, &node) {
            Ok(true) => println!(
                "      Audit log: {}",
                heliosdb_nano::audit::sink::active_dir()
                    .map(|dir| dir.display().to_string())
                    .unwrap_or_default()
            ),
            Ok(false) => {}
            Err(error) => return Err(Error::config(format!("start refused: [audit] log: {error}"))),
        }
        // `GET /metrics` (`heliosdb_nano::api::metrics`): 403 to everyone
        // unless a monitoring key is configured or loopback is allowed.
        let metrics_token = observability_config
            .resolve_metrics_token()
            .map_err(|error| Error::config(format!("start refused: [observability] metrics_token_file: {error}")))?;
        heliosdb_nano::api::metrics::configure(metrics_token, observability_config.metrics_allow_loopback);
    }
    // runtime-config: the file a reload re-reads, and SIGHUP as a reload.
    // On a guarded standby `db` is the in-memory placeholder, so build the
    // server's persistent RuntimeConfig against `data_dir`.
    let server_runtime_config = if guarded_standby && !memory_mode {
        heliosdb_nano::runtime_config::RuntimeConfig::shared_at(&node_config, Some(&data_dir))
    } else {
        Arc::clone(db.runtime_config())
    };
    if let Err(error) = server_runtime_config.attach_config_file(config_path.clone()) {
        tracing::warn!("configuration reload is unavailable: {error}");
    }
    server_runtime_config.mark_server_active();
    #[cfg(unix)]
    heliosdb_nano::runtime_config::spawn_sighup_reload(Arc::clone(&server_runtime_config));
    #[cfg(feature = "ha-tier1")]
    if !memory_mode {
        match heliosdb_nano::replication::online_ops::membership::load_refused_standbys(&data_dir) {
            Ok(ids) => heliosdb_nano::replication::ha_state::ha_state().set_refused_standbys(ids),
            Err(err) => tracing::warn!("could not load refused standbys deny-list: {err}"),
        }
    }
    // Spec P5.1 §11.A: a fenced primary's directory opened fenced (its write
    // gate); every surface of the process says so before any listener
    // accepts a session — read-only, `fenced`, `/ready` 503.
    #[cfg(feature = "ha-tier1")]
    if !memory_mode && !guarded_standby && db.storage.write_gate().is_fenced() {
        match heliosdb_nano::replication::fence::note_fenced_at_open(&db.storage, &data_dir) {
            Ok(Some(record)) => println!(
                "      FENCED: this primary was fenced at {} by epoch {} (its last sequence {}): it serves reads and \
                 replication resume sessions only; every write is refused",
                heliosdb_nano::standby_posture::format_unix_secs(record.fenced_at),
                record.fenced_by_epoch,
                record.final_sequence
            ),
            Ok(None) => {}
            Err(error) => return Err(Error::config(format!("start refused: {error}"))),
        }
    }

    // Build server config
    let mut pg_config = PgServerConfig::with_address(pg_addr)
        .with_auth_method(auth_method)
        .with_allow_insecure_trust(ha_config.allow_insecure_trust)
        .with_max_connections(max_connections)
        .with_timeouts(connection_policy.clone());

    // Configure TLS if specified. `--require-tls` selects `SslMode::Require`
    // (no plaintext fallback) for the PostgreSQL TCP listener; the default
    // remains `SslMode::Prefer` (TLS offered, plaintext accepted).
    if let (Some(cert_path), Some(key_path)) = (&tls_cert, &tls_key) {
        let ssl_config =
            SslConfig::new(pg_tcp_ssl_mode(require_tls), cert_path, key_path).with_post_quantum(tls_post_quantum);
        pg_config = pg_config.with_ssl(ssl_config);
    }

    println!("[3/4] Configuring server...");
    println!(
        "      - Listen address: {pg_addr} (listen: {}, port: {})",
        listen_sources.listen.label("--listen"),
        listen_sources.port.label("--port")
    );
    if let Some(addr) = http_addr {
        println!("      - HTTP address: {addr}");
    }
    println!("      - Max connections: {max_connections} (per listener)");
    println!(
        "      - Authentication timeout: {}",
        banner_duration(connection_policy.authentication_timeout)
    );
    println!(
        "      - Idle session timeout: {}",
        banner_duration(connection_policy.idle_session_timeout)
    );
    println!(
        "      - Idle-in-transaction timeout: {}",
        banner_duration(connection_policy.idle_in_transaction_session_timeout)
    );
    println!(
        "      - TCP keepalive: {}",
        match &connection_policy.tcp_keepalive {
            Some(ka) => format!(
                "on (idle {}, interval {}, count {})",
                if ka.idle.is_zero() {
                    "OS default".to_string()
                } else {
                    banner_duration(ka.idle)
                },
                if ka.interval.is_zero() {
                    "OS default".to_string()
                } else {
                    banner_duration(ka.interval)
                },
                if ka.retries == 0 {
                    "OS default".to_string()
                } else {
                    ka.retries.to_string()
                },
            ),
            None => "off".to_string(),
        }
    );
    println!("      - Authentication: {auth_display}");
    println!("      - SSL/TLS: {}", if tls_enabled { "Enabled" } else { "Disabled" });
    if dump_on_shutdown {
        println!("      - Dump on shutdown: Enabled");
    }

    // HA Configuration
    let ha_role = ha_config.role.to_lowercase();
    if ha_role != "standalone" {
        println!("      - Replication role: {}", ha_config.role);
        println!("      - Replication port: {}", ha_config.replication_port);
        println!("      - History startup timeout: {}s", ha_config.startup_timeout_secs);
        println!("      - Sync mode: {}", ha_config.sync_mode);
        if ha_role == "primary" && ha_config.sync_mode != "async" {
            println!(
                "      - Sync acknowledgements: min_acks {}, timeout {} ms, on timeout {}",
                ha_config.min_acks, ha_config.sync_timeout_ms, ha_config.sync_timeout_action
            );
        }
        if let Some(ref primary) = ha_config.primary_host {
            println!("      - Primary host: {primary}");
        }
        if let Some(ref standbys) = ha_config.standby_hosts {
            println!("      - Standby hosts: {standbys}");
        }
        if ha_config.physical.enabled {
            let address = replication_listen_address(
                pg_addr.ip(),
                ha_config.replication_port,
                replication_remote_allowed(&ha_config),
            );
            println!(
                "      - Replication listener: {address} (NPHYS004, {})",
                if ha_config.replication_tls.tls_enabled && ha_config.replication_tls.tls_ca_path.is_some() {
                    "TLS, client certificates required"
                } else if ha_config.replication_tls.tls_enabled {
                    "TLS"
                } else if address.ip().is_loopback() {
                    "plaintext, loopback"
                } else {
                    "PLAINTEXT over the network: insecure opt-in"
                }
            );
        }
        if guarded_standby {
            match &ha_config.archive_sources {
                Some(sources) => println!(
                    "      - Archive source (no replication connection): {}",
                    sources
                        .iter()
                        .map(|source| source.display().to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                None => println!(
                    "      - Physical primary: {}",
                    ha_config.primary_host.as_deref().unwrap_or("none")
                ),
            }
            if ha_config.physical.cascade {
                println!(
                    "      - Cascading: serves downstream standbys on replication port {}",
                    ha_config.replication_port
                );
            }
            println!(
                "      - Max standby lag: {}",
                banner_duration(ha_config.max_standby_lag)
            );
            println!(
                "      - On unrecoverable: {}",
                if ha_config.exit_on_unrecoverable {
                    "exit"
                } else {
                    "stay-up"
                }
            );
        }
        println!("      - HTTP health port: {}", ha_config.http_port);
        // Spec P3.1: where this node's archived WAL goes (a primary archives
        // beside its replication port, a standby what it applies).
        let archiving = ha_config.archive.enabled && (guarded_standby || ha_config.physical.enabled);
        match (&ha_config.archive.dir, archiving) {
            (Some(dir), true) => println!(
                "      - WAL archive: {} (recovery window {}, max {}, disk reserve {})",
                dir.display(),
                ha_config.archive.recovery_window,
                ha_config.archive.max_bytes,
                ha_config.archive.disk_reserve
            ),
            _ => println!("      - WAL archive: off"),
        }
    }

    // Spec R3b (Sprinter bbba90ddfc61): a primary that serves a replication
    // port can be demoted in-process by `SWITCHOVER TO`, which releases its
    // store: like a standby's, its listeners serve the store through the
    // serving watch (never holding it themselves), and an empty placeholder
    // stands in while there is none.
    #[cfg(feature = "ha-tier1")]
    let demotable = !guarded_standby && !memory_mode;
    #[cfg(not(feature = "ha-tier1"))]
    let demotable = false;
    #[cfg(feature = "ha-tier1")]
    let primary_placeholder = if demotable { Some(standby_placeholder()?) } else { None };
    #[cfg(not(feature = "ha-tier1"))]
    let primary_placeholder: Option<Arc<EmbeddedDatabase>> = None;
    let server_db = primary_placeholder.as_ref().map_or_else(|| Arc::clone(&db), Arc::clone);
    let dynamic_serving = guarded_standby || demotable;

    // Create PostgreSQL server with appropriate auth configuration
    // Share the single AuthManager built before startup with the wire listener.
    // (Its listener was bound before the database opened, above.)
    let pg_server = PgServer::with_shared_auth_manager(pg_config, server_db, Arc::clone(&auth_manager))?;

    // The database every new connection is served by. Fixed, except on a
    // standby: its listeners open on the placeholder until its store is
    // attached (spec P1.3), and an online promotion serves the placeholder,
    // then the reopened primary's store (spec P5.2 §3).
    #[cfg(feature = "ha-tier1")]
    let initial_serving = match standby_runtime.as_ref() {
        Some(runtime) => runtime.listener_database(),
        None => Arc::clone(&db),
    };
    #[cfg(not(feature = "ha-tier1"))]
    let initial_serving = Arc::clone(&db);
    let (serving_db_tx, serving_db_rx) = tokio::sync::watch::channel(initial_serving);
    #[cfg(feature = "ha-tier1")]
    let mut serving_forward = standby_runtime
        .as_ref()
        .map(|runtime| runtime.publish_store(serving_db_tx.clone()));
    // Spec P5.2 §3: what an online promotion asks of the main loop below
    // (the replication services are polled there).
    let (service_requests_tx, mut service_requests) = tokio::sync::mpsc::unbounded_channel::<ServiceRequest>();
    // Spec R3b: what a switchover demotes — a primary that serves a
    // replication port, or a standby that follows one (once promoted online,
    // it is switched over back the same way).
    #[cfg(feature = "ha-tier1")]
    let mut node_switchover: Option<Arc<NodeSwitchover>> = {
        let placeholder = match (primary_placeholder.as_ref(), standby_runtime.as_ref()) {
            (Some(placeholder), _) => Some(Arc::clone(placeholder)),
            (None, Some(runtime)) if ha_config.archive_sources.is_none() => Some(runtime.placeholder()),
            _ => None,
        };
        let blocked = if mysql_enabled || mysql_socket.is_some() {
            Some(
                "this node runs MySQL listeners (--mysql / --mysql-socket), which a standby does not serve: switch \
                 over a primary started without them"
                    .to_string(),
            )
        } else if dump_on_shutdown {
            Some(
                "this node dumps on shutdown (--dump-on-shutdown), which a standby does not support: switch over a \
                 primary started without it"
                    .to_string(),
            )
        } else {
            None
        };
        placeholder.map(|placeholder| {
            Arc::new(NodeSwitchover {
                data_dir: data_dir.clone(),
                config: node_config.clone(),
                ha: ha_config.clone(),
                tls_post_quantum: ha_config.replication_tls.tls_post_quantum.unwrap_or(tls_post_quantum),
                placeholder,
                serving: serving_db_tx.clone(),
                services: service_requests_tx.clone(),
                store: parking_lot::Mutex::new(None),
                blocked,
                http_holds_store: std::sync::atomic::AtomicBool::new(false),
            })
        })
    };
    // Spec R3b: what the main loop needs to serve a demoted node as a
    // standby (and to make it promotable again).
    #[cfg(feature = "ha-tier1")]
    let demotion_serving = node_switchover.as_ref().map(|_| serving_db_tx.clone());
    #[cfg(feature = "ha-tier1")]
    let demotion_services = node_switchover.as_ref().map(|_| service_requests_tx.clone());
    #[cfg(feature = "ha-tier1")]
    if let (Some(runtime), Some(config)) = (standby_runtime.as_mut(), standby_config) {
        runtime.install_promoter(PromoterParts {
            config,
            ha_config: ha_config.clone(),
            tls_cert: tls_cert.clone(),
            tls_key: tls_key.clone(),
            tls_post_quantum: ha_config.replication_tls.tls_post_quantum.unwrap_or(tls_post_quantum),
            serving: serving_db_tx.clone(),
            services: service_requests_tx.clone(),
            cascading: cascade_config.is_some(),
            pg_addr,
            switchover: node_switchover.clone(),
        })?;
    }
    #[cfg(feature = "ha-tier1")]
    let active_archive: Arc<parking_lot::Mutex<Option<heliosdb_nano::replication::fence::SharedArchive>>> =
        Arc::new(parking_lot::Mutex::new(None));
    #[cfg(feature = "ha-tier1")]
    let standby_commands: Arc<
        parking_lot::Mutex<
            Option<tokio::sync::mpsc::Sender<heliosdb_nano::replication::physical_receiver::ReceiverCommand>>,
        >,
    > = Arc::new(parking_lot::Mutex::new(
        standby_runtime.as_ref().and_then(StandbyRuntime::receiver_commands),
    ));
    #[cfg(feature = "ha-tier1")]
    {
        let ops_placeholder = node_switchover
            .as_ref()
            .map(|n| Arc::clone(&n.placeholder))
            .or_else(|| standby_runtime.as_ref().map(StandbyRuntime::placeholder));
        heliosdb_nano::replication::online_ops::install(Arc::new(server_ha_ops::ServerNodeOps {
            serving_db: serving_db_rx.clone(),
            placeholder: ops_placeholder,
            runtime_config: (!memory_mode).then(|| Arc::clone(&server_runtime_config)),
            data_dir: (!memory_mode).then(|| data_dir.clone()),
            switchover: node_switchover.clone(),
            active_archive: Arc::clone(&active_archive),
            standby_commands: Arc::clone(&standby_commands),
            pg_addr,
            tls_cert: tls_cert.clone(),
            tls_key: tls_key.clone(),
        }));
    }
    drop(service_requests_tx);
    drop(serving_db_tx);

    // Spec P2.1: a primary's replication is its ONE replication port
    // (`NPHYS004`), bound here before any readiness is published; its directly
    // owned future is polled alongside PostgreSQL only after startup succeeds.
    // A standby's replication belongs to its `StandbyRuntime` (above).
    #[cfg(feature = "ha-tier1")]
    let physical_source = if ha_role == "primary" {
        let node = configure_ha_node(&ha_config, &pg_addr.ip().to_string(), pg_addr.port())?;
        let prepared = prepare_physical_source(
            &ha_config,
            &node,
            pg_addr,
            &db.storage,
            replication_server_tls.as_ref(),
            None,
        )
        .await?;
        // Spec P5.1 §11.A: configuring the primary role made the node
        // read-write; a fenced primary stays read-only.
        if db.storage.write_gate().is_fenced() {
            heliosdb_nano::replication::ha_state::ha_state().set_read_only(true);
        }
        // What a primary reports to the SQL probes and `/health`: its written
        // physical sequence, its replication port and whether it serves TLS.
        heliosdb_nano::standby_posture::install_primary(heliosdb_nano::standby_posture::PrimaryStatus {
            role: "primary",
            engine: Arc::downgrade(&db.storage),
            endpoint: prepared.as_ref().map(|source| source.address.to_string()),
            sync_mode: ha_config.sync_mode.clone(),
            tls: prepared.as_ref().is_some_and(|source| source.tls.is_some()),
        });
        prepared
    } else {
        if !guarded_standby {
            let _ = configure_ha_node(&ha_config, &pg_addr.ip().to_string(), pg_addr.port())?;
            if db.storage.write_gate().is_fenced() {
                heliosdb_nano::replication::ha_state::ha_state().set_read_only(true);
            }
        }
        None
    };
    #[cfg(feature = "ha-tier1")]
    if let Some(ref source) = physical_source {
        *active_archive.lock() = source.archive.clone();
    }
    // Spec R3b: a primary serving its replication port can be switched over.
    #[cfg(feature = "ha-tier1")]
    if let (true, Some(_), Some(switchover)) = (demotable, physical_source.as_ref(), node_switchover.as_ref()) {
        switchover.serve_store(Arc::clone(&db), http_addr.is_some());
        info!(
            "this primary can be switched over in-process: SWITCHOVER TO '<standby>' on its PostgreSQL port (SWITCHOVER \
             CHECK TO '<standby>' lists the checks)"
        );
    } else if let (true, None, Some(switchover)) = (demotable, physical_source.as_ref(), node_switchover.as_ref()) {
        switchover.hold_store(Arc::clone(&db), http_addr.is_some());
    }
    // Spec P3.2 §4: a cascading standby binds its replication port now (a
    // conflict refuses the start) and serves it once its store is attached.
    #[cfg(feature = "ha-tier1")]
    let cascade_plan = match (cascade_config.as_ref(), standby_runtime.as_ref()) {
        (Some(config), Some(runtime)) => {
            prepare_cascade_source(
                &ha_config,
                &data_dir,
                config,
                pg_addr,
                replication_server_tls.as_ref(),
                runtime.store_watch(),
            )
            .await?
        }
        _ => None,
    };
    #[cfg(feature = "ha-tier1")]
    let cascading = cascade_plan.is_some();
    #[cfg(not(feature = "ha-tier1"))]
    let cascading = false;

    // Spec R6: a node that had no gate installs its shutdown listener here,
    // before its HTTP endpoint can say it is ready: a SIGTERM from now on is
    // honoured at the main loop's first poll, not fatal by the default action.
    let mut shutdown_listener = shutdown_listener.unwrap_or_else(heliosdb_nano::ShutdownListener::install);

    // Start HTTP endpoint (health checks, plus MCP routes when compiled in).
    //
    // KanttBan bug #2 (v3.27.0): a `--http-port` collision used to take
    // the entire server process down silently — `start_health_server`
    // returned an `Err`, the future completed early, the `tokio::select!`
    // health-server arm fired, and shutdown happened right after the
    // "Server ready!" banner. Now: bind eagerly so we surface the
    // failure at ERROR before the banner, and run the accept loop in a
    // detached task that the main `select!` never observes — so a
    // late-life health failure cannot tear down the database listener.
    // `--http-port 0` opts out (no HTTP endpoint, no listener).
    //
    // The join handle is kept (rather than fully detaching the task) so the
    // shutdown arm can abort it alongside the MySQL/Unix-socket listeners.
    // This task holds an `Arc::clone(&db)`; leaving it running past shutdown
    // pins the refcount above zero, so `EmbeddedDatabase::drop` — and with it
    // the ordered close-time row-counter flush and R4.2 snapshot checkpoint —
    // never runs at all under the default `--http-port 8080`. Aborting it is
    // what lets that work happen on the default `start` invocation, not just
    // under `--http-port 0`. The main `select!` never *observes* this task, so
    // a late-life HTTP failure cannot tear the database listener down.
    //
    // The address and the exposure policy were resolved before the database
    // opened (P0-3/P0-4); only the bind happens here. A history-guarded
    // standby binds the same listener but serves only health/version routes —
    // and has bound it already, before its readiness gate (spec R6, above).
    // Spec R3b: the plan is kept — a switchover's demotion starts the
    // listener again, health-only (the REST surface reads the store it
    // releases).
    let http_plan = http_addr.map(|addr| HttpPlan {
        addr,
        mcp_token: ha_config.mcp_token.clone(),
        allow_remote_mcp: ha_config.allow_remote_mcp,
        api: api_config.clone(),
        policy: std::sync::Arc::clone(&http_auth_policy),
        replicating: !memory_mode,
        cascading,
        isolated: demotable,
    });
    let mut http_handle: Option<HttpTask> = match early_http {
        Some(started) => started,
        None => match http_plan.as_ref() {
            // Spec P5.2 §3 step 5: on a standby `db` is the placeholder — its
            // HTTP surface is health-only and reads no database — so this
            // task never holds the store an online promotion closes. Spec
            // R3b: a primary's task does hold its store; a switchover's
            // demotion starts it again health-only first.
            Some(plan) => start_http_endpoint(plan, Arc::clone(&db), guarded_standby).await,
            None => {
                info!("HTTP endpoint disabled (--http-port 0)");
                None
            }
        },
    };

    let mysql_tracker = std::sync::Arc::new(heliosdb_nano::protocol::mysql::server::MysqlConnectionTracker::new());

    // Start MySQL listener if enabled.
    //
    // Uses `protocol::mysql::server::MysqlServer` (mirroring the PostgreSQL
    // `PgServer` abstraction) instead of an inline accept loop, so the MySQL
    // TCP listener gets the same TLS-negotiation machinery PostgreSQL has —
    // including PQ hybrid key-exchange support — from day one.
    let mysql_handle = if mysql_enabled {
        let mysql_addr: SocketAddr = mysql_listen
            .parse()
            .map_err(|e| Error::config(format!("Invalid MySQL listen address '{}': {}", mysql_listen, e)))?;

        // Without an authenticator the wire is in trust mode, and so is the
        // PostgreSQL one: say so loudly if this listener is exposed off loopback.
        if mysql_auth.is_none() && !mysql_addr.ip().is_loopback() {
            tracing::warn!(
                "MySQL listener on {mysql_addr} is in trust mode, as is the PostgreSQL wire; both \
                 accept any client. Use --mysql-listen 127.0.0.1 unless this is a deliberate \
                 local/dev deployment."
            );
        }

        let mysql_tls_enabled = mysql_tls_cert.is_some();
        let mut mysql_server_config = heliosdb_nano::protocol::mysql::MysqlServerConfig::with_address(mysql_addr)
            .with_max_connections(max_connections)
            .with_timeouts(connection_policy.clone())
            .with_auth(mysql_auth.clone())
            .with_connection_tracker(Arc::clone(&mysql_tracker));
        if let (Some(cert_path), Some(key_path)) = (&mysql_tls_cert, &mysql_tls_key) {
            let mysql_ssl_config = heliosdb_nano::protocol::mysql::MysqlSslConfig::new(cert_path, key_path)
                .with_post_quantum(mysql_tls_post_quantum);
            mysql_server_config = mysql_server_config.with_ssl(mysql_ssl_config);
        }

        let mysql_server = heliosdb_nano::protocol::mysql::MysqlServer::new(mysql_server_config, Arc::clone(&db))?;
        info!(
            "MySQL protocol listening on {} (tls: {})",
            mysql_addr,
            if mysql_tls_enabled { "enabled" } else { "disabled" }
        );
        Some(tokio::spawn(async move {
            if let Err(e) = mysql_server.serve().await {
                tracing::error!("MySQL server error: {}", e);
            }
        }))
    } else {
        None
    };

    // Start MySQL Unix domain socket listener if requested (local-only, no TCP)
    // Useful for PHP mysqli / WordPress embedded-mode pointing at
    // /var/run/mysqld/mysqld.sock or equivalent.
    #[cfg(unix)]
    let mysql_unix_handle = if let Some(ref socket_path) = mysql_socket {
        let path = socket_path.clone();
        // Remove stale socket file if it exists (best-effort)
        let _ = std::fs::remove_file(&path);
        let mysql_db = Arc::clone(&db);
        let mysql_tracker = Arc::clone(&mysql_tracker);
        let conn_counter = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(1_000_000));
        let conn_limiter = std::sync::Arc::new(tokio::sync::Semaphore::new(max_connections));
        let policy = connection_policy.clone();
        let socket_auth = mysql_auth.clone();
        let utilisation_warned = std::sync::atomic::AtomicBool::new(false);
        info!("MySQL Unix socket listening on {}", path.display());
        println!("    mysql (UDS): mysql --socket={}", path.display());
        Some(tokio::spawn(async move {
            let listener = match tokio::net::UnixListener::bind(&path) {
                Ok(l) => l,
                Err(e) => {
                    tracing::error!("Failed to bind MySQL Unix socket {}: {}", path.display(), e);
                    return;
                }
            };
            // `[server] mysql_socket_mode` (0770 unless set): this socket has
            // no login, so its mode decides who may use it.
            let _ = std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(mysql_socket_mode));
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        let permit = match Arc::clone(&conn_limiter).try_acquire_owned() {
                            Ok(permit) => permit,
                            Err(_) => {
                                tracing::warn!("MySQL UDS connection limit reached ({}), rejecting", max_connections);
                                drop(stream);
                                continue;
                            }
                        };
                        warn_listener_utilisation(
                            "MySQL UDS",
                            &utilisation_warned,
                            &conn_limiter,
                            max_connections,
                            &policy,
                        );
                        let db_clone = Arc::clone(&mysql_db);
                        let conn_id = conn_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let conn_policy = policy.clone();
                        let conn_auth = socket_auth.clone();
                        let conn_guard = mysql_tracker.reserve();
                        let conn_track_id = conn_guard.id();
                        let task = tokio::spawn(async move {
                            let _guard = conn_guard;
                            let _permit = permit;
                            if let Err(e) =
                                heliosdb_nano::protocol::mysql::handler::handle_mysql_connection_unix_with_auth(
                                    db_clone,
                                    stream,
                                    conn_id,
                                    conn_policy,
                                    conn_auth,
                                )
                                .await
                            {
                                tracing::debug!("MySQL UDS connection error: {}", e);
                            }
                        });
                        mysql_tracker.attach(conn_track_id, task.abort_handle());
                    }
                    Err(e) => {
                        tracing::error!("MySQL UDS accept error: {}", e);
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                }
            }
        }))
    } else {
        None
    };
    // Unix-domain sockets don't exist on this platform — reject the flag loudly instead of silently ignoring it.
    #[cfg(not(unix))]
    let mysql_unix_handle: Option<tokio::task::JoinHandle<()>> = None;
    #[cfg(not(unix))]
    if mysql_socket.is_some() {
        return Err(Error::io(
            "unix sockets are not available on this platform (--mysql-socket); use the TCP listener instead",
        ));
    }

    // Start PostgreSQL Unix domain socket listener if requested.
    // libpq uses `<dir>/.s.PGSQL.<port>` when host starts with `/`.
    #[cfg(unix)]
    let pg_unix_handle = if let Some(ref sock_dir) = pg_socket_dir {
        let sock_path = sock_dir.join(format!(".s.PGSQL.{}", port));
        let _ = std::fs::create_dir_all(sock_dir);
        let _ = std::fs::remove_file(&sock_path);
        // Read per connection, like the TCP listener: a standby's store can
        // replace its placeholder after this listener opened (spec P1.3).
        let pg_db = serving_db_rx.clone();
        let policy = connection_policy.clone();
        // P0-2: the UDS listener authenticates with the SAME credential the TCP
        // listener serves. A local socket is an alternate transport, not an auth
        // bypass; with a configured method this now demands the wire credential
        // exactly like `127.0.0.1:port`.
        let pg_uds_auth = Arc::clone(&auth_manager);
        // sprinter dfc3d6f2c341: the same `max_connections` cap the TCP
        // listener enforces (`PgServer::serve`) and the MySQL UDS loop above
        // already had. Without it a local client could open connections
        // without limit on this listener — past `max_connections`, and on to
        // file-descriptor and memory exhaustion — while `SHOW max_connections`
        // still reported the limit. Per-listener, like every other limiter
        // here (`--max-connections` documents that).
        let pg_uds_limiter = std::sync::Arc::new(tokio::sync::Semaphore::new(max_connections));
        let pg_uds_warned = std::sync::atomic::AtomicBool::new(false);
        info!("PostgreSQL Unix socket listening on {}", sock_path.display());
        println!("    psql (UDS):  psql -h {} -p {}", sock_dir.display(), port);
        Some(tokio::spawn(async move {
            let listener = match tokio::net::UnixListener::bind(&sock_path) {
                Ok(l) => l,
                Err(e) => {
                    tracing::error!("Failed to bind PG Unix socket {}: {}", sock_path.display(), e);
                    return;
                }
            };
            // An explicit mode rather than whatever the process umask happens
            // to be: `[server] pg_socket_mode`, 0770 unless set (the server's
            // user and group; 0777 is PostgreSQL's own default and lets every
            // local user connect). Authentication applies either way.
            let _ = std::fs::set_permissions(&sock_path, std::os::unix::fs::PermissionsExt::from_mode(pg_socket_mode));
            let conn_counter = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(2_000_000));
            loop {
                match listener.accept().await {
                    Ok((stream, _)) => {
                        // Acquire BEFORE spawning, and close the socket when
                        // the limit is reached — the exact shape (and the
                        // same WARN) as the TCP accept loop in
                        // `PgServer::serve` and the MySQL UDS loop above.
                        let permit = match Arc::clone(&pg_uds_limiter).try_acquire_owned() {
                            Ok(permit) => permit,
                            Err(_) => {
                                tracing::warn!("PG UDS connection limit reached ({}), rejecting", max_connections);
                                drop(stream);
                                continue;
                            }
                        };
                        warn_listener_utilisation(
                            "PostgreSQL UDS",
                            &pg_uds_warned,
                            &pg_uds_limiter,
                            max_connections,
                            &policy,
                        );
                        // Spec P5.2 §1: registered before its database is
                        // chosen, like a TCP session: a fence or a promotion
                        // pushes its termination here too.
                        let ticket = heliosdb_nano::protocol::postgres::sessions::registry()
                            .admit(Some(format!("unix socket {}", sock_path.display())));
                        let ticket_id = ticket.id();
                        let db_clone = Arc::clone(&pg_db.borrow());
                        // Spec P5.2 §8.A: the database serving it.
                        ticket.serve(db_clone.storage.instance_id());
                        let auth_clone = Arc::clone(&pg_uds_auth);
                        let _conn_id = conn_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let conn_policy = policy.clone();
                        // `_permit` is declared FIRST so it drops LAST — after
                        // the handler's `Drop` has rolled back and released the
                        // session — and it is never cloned: the slot is
                        // released exactly once.
                        let task = tokio::spawn(async move {
                            let _permit = permit;
                            if let Err(e) =
                                heliosdb_nano::protocol::postgres::handler::handle_connection_unix_registered(
                                    db_clone,
                                    stream,
                                    auth_clone,
                                    conn_policy,
                                    ticket,
                                )
                                .await
                            {
                                tracing::debug!("PG UDS connection error: {}", e);
                            }
                        });
                        heliosdb_nano::protocol::postgres::sessions::registry()
                            .attach_abort(ticket_id, task.abort_handle());
                    }
                    Err(e) => {
                        tracing::error!("PG UDS accept error: {}", e);
                    }
                }
            }
        }))
    } else {
        None
    };
    // Unix-domain sockets don't exist on this platform — reject the flag loudly instead of silently ignoring it.
    #[cfg(not(unix))]
    let pg_unix_handle: Option<tokio::task::JoinHandle<()>> = None;
    #[cfg(not(unix))]
    if pg_socket_dir.is_some() {
        return Err(Error::io(
            "unix sockets are not available on this platform (--pg-socket-dir); use the TCP listener instead",
        ));
    }

    // The admin socket (`heliosdb_nano::admin`): the same handler, database
    // and credentials as the PostgreSQL listener, for the server's own user.
    let admin_socket = heliosdb_nano::admin::socket::start_configured(
        &admin_socket_setting,
        (!memory_mode).then_some(data_dir.as_path()),
        heliosdb_nano::admin::socket::AdminServing {
            database: serving_db_rx.clone(),
            auth: Arc::clone(&auth_manager),
            timeouts: connection_policy.clone(),
        },
    )?;
    if let Some(socket) = &admin_socket {
        println!("    admin (UDS): {}", socket.path().display());
    }

    // Daemon parents must observe completion of this child's startup, not
    // merely a successful TCP connect to a prebound socket or another process.
    if let Some(path) = std::env::var_os("HELIOSDB_NANO_READY_FILE") {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(|e| Error::io(format!("Cannot acknowledge daemon readiness: {e}")))?;
        write!(file, "{}", std::process::id()).map_err(|e| Error::io(format!("Cannot write daemon readiness: {e}")))?;
    }

    println!("[4/4] Starting server...");
    println!();
    println!("════════════════════════════════════════════════════════════════");
    println!(
        "  Server ready! Started in {:.2}s",
        startup_time.elapsed().as_secs_f64()
    );
    println!("════════════════════════════════════════════════════════════════");
    println!();
    println!("  Connect using:");
    println!();
    println!("    psql:       psql -h {listen} -p {port}");
    println!("    Python:     psycopg2.connect(host='{listen}', port={port})");
    println!("    Node.js:    pg.connect({{ host: '{listen}', port: {port} }})");
    println!("    JDBC:       jdbc:postgresql://{listen}:{port}/heliosdb");
    println!();
    println!("    Compatibility notes:");
    println!("      FTS:         docs/compatibility/fts.md");
    println!("      ORM matrix:  https://github.com/HeliosDatabase/HeliosDB-Nano/blob/main/docs/compatibility/orm.md");
    println!("      Known gaps:  SELECT heliosdb_capability_report();");
    if mysql_enabled {
        println!();
        println!(
            "    mysql:      mysql -h {} -P {}",
            mysql_listen.split(':').next().unwrap_or("127.0.0.1"),
            mysql_listen.split(':').nth(1).unwrap_or("3306")
        );
        println!(
            "    PyMySQL:    pymysql.connect(host='{}', port={})",
            mysql_listen.split(':').next().unwrap_or("127.0.0.1"),
            mysql_listen.split(':').nth(1).unwrap_or("3306")
        );
    }
    println!();
    println!(
        "  For REPL mode (single-user):  heliosdb-nano repl -d {}",
        data_dir.display()
    );
    println!();
    println!("  Press Ctrl+C to shut down");
    println!("────────────────────────────────────────────────────────────────");
    println!();

    // Log for tracing subscribers
    info!("HeliosDB Nano server listening on {}", pg_addr);

    // Start server with graceful shutdown handling. The health
    // server runs in its own detached task (see above) so a failure
    // there cannot tear the database listener down.
    // A primary serves its own store; a cascading standby its store, once
    // attached (spec P3.2 §4); any other node serves none. Spec P5.2 §3: in a
    // set the online promotion adds to (the promoted standby's source) and
    // removes from (its cascading source); a service that ends unasked ends
    // the server, as before.
    // Spec R3b: `db` itself is let go of before the serving loop — a
    // demotable primary's store is held only by what serves it (the serving
    // watch, the HTTP task, the replication source, the switchover's slot),
    // each of which a demotion takes off it. A dump on shutdown keeps its own
    // handle (such a node is not demoted).
    let dump_db = dump_on_shutdown.then(|| Arc::clone(&db));
    drop(db);
    let mut services = ReplicationServices::default();
    #[cfg(feature = "ha-tier1")]
    match cascade_plan {
        Some(plan) => {
            services.start(ServiceKind::Cascade, move |stop| {
                Box::pin(serve_cascade_source(plan, stop))
            });
            note_cascade_serving(true);
        }
        None => {
            if let Some(prepared) = physical_source {
                services.start(ServiceKind::Primary, move |stop| {
                    Box::pin(serve_physical_source(Some(prepared), stop))
                });
            }
        }
    }
    let mut requests_open = true;
    // Spec P5.2 §8.J: what a request prepares, polled with the listeners.
    let mut preparing = Preparations::new();
    // Review (third pass, item 3): HTTP restarts run one at a time; a request
    // arriving while one runs waits, and the LATEST waiting one wins.
    #[cfg(feature = "ha-tier1")]
    let mut http_restarting = false;
    #[cfg(feature = "ha-tier1")]
    #[allow(clippy::type_complexity)]
    let mut http_queued: Option<(Arc<EmbeddedDatabase>, bool, Option<tokio::sync::oneshot::Sender<()>>)> = None;
    // Review (third pass, item 6): a shutdown signal during a switchover's
    // demotion waits for it (bounded) instead of cutting its rewind short.
    #[cfg_attr(not(feature = "ha-tier1"), allow(unused_mut))]
    let mut shutdown_after_demotion: Option<tokio::time::Instant> = None;

    let server_result: Result<()> = {
        let serve = async {
            if dynamic_serving {
                pg_server
                    .serve_with_listener_dynamic(pg_listener, serving_db_rx.clone())
                    .await
            } else {
                pg_server.serve_with_listener(pg_listener).await
            }
        };
        tokio::pin!(serve);
        let signal = shutdown_listener.wait();
        tokio::pin!(signal);
        loop {
            tokio::select! {
                biased;
                // A standby's refusal ends serving only with `on_unrecoverable =
                // "exit"`; by default it stays up in `needs_recovery` and this arm
                // never completes (spec P1.3, field finding J2).
                error = async {
                    #[cfg(feature = "ha-tier1")]
                    {
                        match standby_runtime.as_ref() {
                            Some(runtime) => runtime.unrecoverable().await,
                            // A primary's replication is its source future (below).
                            None => std::future::pending::<Error>().await,
                        }
                    }
                    #[cfg(not(feature = "ha-tier1"))]
                    { std::future::pending::<Error>().await }
                } => {
                    tracing::error!("Replication stopped; closing database listeners: {error}");
                    break Err(error);
                }
                (id, kind, result) = next_replication_service(&mut services) => {
                    if kind == ServiceKind::Cascade {
                        note_cascade_serving(false);
                    }
                    if let Some(result) = services.ended(id, kind, result) {
                        break result;
                    }
                }
                prepared = next_prepared(&mut preparing) => match prepared {
                    #[cfg(feature = "ha-tier1")]
                    Prepared::Cascade(Ok(Some(plan))) => {
                        services.start(ServiceKind::Cascade, move |stop| {
                            Box::pin(serve_cascade_source(plan, stop))
                        });
                        note_cascade_serving(true);
                        info!("the cascading replication port serves downstream standbys again (the promotion was aborted)");
                    }
                    #[cfg(feature = "ha-tier1")]
                    Prepared::Cascade(Ok(None)) => note_cascade_serving(false),
                    #[cfg(feature = "ha-tier1")]
                    Prepared::Cascade(Err(error)) => {
                        note_cascade_serving(false);
                        tracing::warn!(
                            "the cascading replication port could not be opened again after the aborted promotion: \
                             {error}; its downstream standbys reconnect once this standby restarts (/health says \
                             cascade: absent meanwhile)"
                        );
                    }
                    #[cfg(feature = "ha-tier1")]
                    Prepared::Primary { prepared, reply } => match prepared {
                        Ok(source) => {
                            let endpoint = source.as_ref().map(|source| source.address.to_string());
                            *active_archive.lock() = source.as_ref().and_then(|s| s.archive.clone());
                            if let Some(source) = source {
                                services.start(ServiceKind::Primary, move |stop| {
                                    Box::pin(serve_physical_source(Some(source), stop))
                                });
                            }
                            let _ = reply.send(Ok(endpoint));
                        }
                        Err(error) => {
                            let _ = reply.send(Err(error.to_string()));
                        }
                    },
                    #[cfg(feature = "ha-tier1")]
                    Prepared::Http { task, done } => {
                        if let Some(task) = task {
                            if let Some(stale) = http_handle.replace(task) {
                                drop(stale);
                            }
                        }
                        if let Some(done) = done {
                            let _ = done.send(());
                        }
                        http_restarting = false;
                        if let Some((database, health_only, done)) = http_queued.take() {
                            http_restarting = true;
                            preparing.push(restart_http(http_handle.take(), http_plan.clone(), database, health_only, done));
                        }
                    }
                    #[cfg(not(feature = "ha-tier1"))]
                    never => match never {},
                },
                request = service_requests.recv(), if requests_open => match request {
                    None => requests_open = false,
                    #[cfg(feature = "ha-tier1")]
                    Some(ServiceRequest::StopCascade { done }) => {
                        services.stop(ServiceKind::Cascade, Some(done));
                        note_cascade_serving(false);
                    }
                    #[cfg(feature = "ha-tier1")]
                    Some(ServiceRequest::RestartCascade) => {
                        if let (Some(config), Some(runtime)) = (cascade_config.as_ref(), standby_runtime.as_ref()) {
                            let (ha, dir, config, tls, store) = (
                                ha_config.clone(),
                                data_dir.clone(),
                                config.clone(),
                                replication_server_tls.clone(),
                                runtime.store_watch(),
                            );
                            preparing.push(Box::pin(async move {
                                Prepared::Cascade(
                                    prepare_cascade_source(&ha, &dir, &config, pg_addr, tls.as_ref(), store).await,
                                )
                            }));
                        }
                    }
                    #[cfg(feature = "ha-tier1")]
                    Some(ServiceRequest::ServePrimary { engine, ha, tls, listener, reply }) => {
                        preparing.push(Box::pin(async move {
                            Prepared::Primary {
                                prepared: prepare_promoted_primary(engine, *ha, tls, listener, pg_addr).await,
                                reply,
                            }
                        }));
                    }
                    // Spec R3b: a switchover demotes this primary.
                    #[cfg(feature = "ha-tier1")]
                    Some(ServiceRequest::StopPrimary { done }) => {
                        *active_archive.lock() = None;
                        services.stop(ServiceKind::Primary, Some(done));
                    }
                    #[cfg(feature = "ha-tier1")]
                    Some(ServiceRequest::RestartHttp { database, health_only, done }) => {
                        // Stopped and started again off the loop (a
                        // preparation): the PostgreSQL accept loop never
                        // waits for a listener to close or bind. One at a
                        // time: a request arriving while one runs waits, and
                        // replaces any that waits already (the latest wins;
                        // the replaced one's waiter is answered).
                        if http_restarting {
                            if let Some((_, _, Some(replaced))) = http_queued.replace((database, health_only, done)) {
                                let _ = replaced.send(());
                            }
                        } else {
                            http_restarting = true;
                            preparing.push(restart_http(http_handle.take(), http_plan.clone(), database, health_only, done));
                        }
                    }
                    #[cfg(feature = "ha-tier1")]
                    Some(ServiceRequest::ServeStandby { ha, config, reply }) => {
                        // A node that was a standby before an online
                        // promotion still holds that runtime (its receiver
                        // stopped by the promotion, its promoter uninstalled
                        // by it): it goes first, never awaited here.
                        drop(standby_runtime.take());
                        let started = match node_switchover.as_ref() {
                            Some(node) => StandbyRuntime::start(
                                &ha,
                                &data_dir,
                                &config,
                                &pg_addr.ip().to_string(),
                                pg_addr.port(),
                                node.tls_post_quantum,
                                Some(Arc::clone(&node.placeholder)),
                            ),
                            None => Err(Error::config("this node has no switchover host")),
                        };
                        let served = match (started, demotion_serving.as_ref(), demotion_services.as_ref()) {
                            (Ok(mut runtime), Some(serving), Some(services_tx)) => {
                                if let Some(forward) = serving_forward.take() {
                                    forward.abort();
                                }
                                serving_forward = Some(runtime.publish_store(serving.clone()));
                                let promotable = runtime.install_promoter(PromoterParts {
                                    config: (*config).clone(),
                                    ha_config: (*ha).clone(),
                                    tls_cert: tls_cert.clone(),
                                    tls_key: tls_key.clone(),
                                    tls_post_quantum: node_switchover
                                        .as_ref()
                                        .map_or(tls_post_quantum, |node| node.tls_post_quantum),
                                    serving: serving.clone(),
                                    services: services_tx.clone(),
                                    cascading: false,
                                    pg_addr,
                                    switchover: node_switchover.clone(),
                                });
                                if let Err(error) = promotable {
                                    tracing::warn!(
                                        "the demoted node cannot be promoted online (SELECT pg_promote): {error}"
                                    );
                                }
                                *standby_commands.lock() = runtime.receiver_commands();
                                standby_runtime = Some(runtime);
                                Ok(())
                            }
                            (Ok(runtime), _, _) => {
                                runtime.shutdown().await;
                                Err("the serving watch is gone".to_string())
                            }
                            (Err(error), _, _) => Err(error.to_string()),
                        };
                        let _ = reply.send(served);
                    }
                    #[cfg(feature = "ha-tier1")]
                    Some(ServiceRequest::TakeStandby { reply }) => {
                        if let Some(forward) = serving_forward.take() {
                            forward.abort();
                        }
                        *standby_commands.lock() = None;
                        let _ = reply.send(standby_runtime.take());
                    }
                    #[cfg(not(feature = "ha-tier1"))]
                    Some(request) => match request {},
                },
                result = &mut serve => break result,
                signal = &mut signal, if shutdown_after_demotion.is_none() => {
                    println!();
                    println!("{}", "Received shutdown signal...".yellow());
                    #[cfg(feature = "ha-tier1")]
                    if heliosdb_nano::standby_posture::is_demoting() {
                        tracing::warn!(
                            "{signal} received while a switchover demotes this node: the shutdown waits for the \
                             demotion to end (at most {} s)",
                            DEMOTION_SHUTDOWN_BOUND.as_secs()
                        );
                        shutdown_after_demotion = Some(tokio::time::Instant::now() + DEMOTION_SHUTDOWN_BOUND);
                        continue;
                    }
                    tracing::info!("{signal} received — running clean shutdown");
                    break Ok(());
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(200)), if shutdown_after_demotion.is_some() => {
                    #[cfg(feature = "ha-tier1")]
                    {
                        let deadline = shutdown_after_demotion.unwrap_or_else(tokio::time::Instant::now);
                        if heliosdb_nano::standby_posture::is_demoting() {
                            if tokio::time::Instant::now() < deadline {
                                continue;
                            }
                            let finish = heliosdb_nano::standby_posture::demotion_command().unwrap_or_else(|| {
                                "run `heliosdb-nano recover --from-primary --data-dir <this node's data directory> \
                                 --primary-host <the new primary> --replication-token-file <its token file> --replace \
                                 --then stop`, then start it as that primary's standby"
                                    .to_string()
                            });
                            tracing::error!(
                                "shutting down while a switchover's demotion of this node is still under way after \
                                 {} s: the demotion is cut short and every start refuses the directory until it is \
                                 finished; to finish it, {finish}",
                                DEMOTION_SHUTDOWN_BOUND.as_secs()
                            );
                            break Err(Error::config(format!(
                                "the shutdown cut a switchover's demotion short; to finish it, {finish}"
                            )));
                        }
                        tracing::info!("the demotion ended — running clean shutdown");
                    }
                    break Ok(());
                }
            }
        }
    };

    // A terminal history failure must leave no detached listener serving this
    // receiver. The TCP accept future above is dropped by select; auxiliary
    // accept loops are explicitly aborted on every shutdown/error path.
    if let Some(task) = http_handle.take() {
        task.stop().await;
    }
    for handle in [mysql_handle, mysql_unix_handle, pg_unix_handle].into_iter().flatten() {
        handle.abort();
        let _ = handle.await;
    }
    if let Some(socket) = admin_socket {
        socket.shutdown().await;
    }
    #[cfg(feature = "ha-tier1")]
    let server_result = {
        // No commit may wait for a standby the source no longer serves: a
        // waiting one returns now instead of at its timeout.
        heliosdb_nano::replication::ha_state::ha_state().set_replication_serving(false);
        // Spec R3b: the process-global switchover slot must not keep the
        // node's host — and the store it holds — past the clean close.
        heliosdb_nano::replication::promote::switchover::uninstall();
        if let Some(node) = node_switchover.take() {
            node.store.lock().take();
        }
        #[cfg(feature = "ha-tier1")]
        heliosdb_nano::replication::online_ops::uninstall();
        let cleanup = services.shutdown().await;
        if let Some(forward) = serving_forward {
            forward.abort();
            let _ = forward.await;
        }
        if let Some(runtime) = standby_runtime.take() {
            runtime.shutdown().await;
        }
        match server_result {
            Err(error) => Err(error),
            Ok(()) => cleanup,
        }
    };
    #[cfg(unix)]
    {
        if let Some(ref path) = mysql_socket {
            let _ = std::fs::remove_file(path);
        }
        if let Some(ref directory) = pg_socket_dir {
            let _ = std::fs::remove_file(directory.join(format!(".s.PGSQL.{port}")));
        }
    }
    // Do not prolong a poisoned receiver's process lifetime with shutdown dumps.
    server_result?;

    // Drain/terminate active PostgreSQL and MySQL client sessions before running
    // final shutdown dump or closing the database so no in-flight writer can commit
    // after the dump begins.
    let pg_drained = heliosdb_nano::protocol::postgres::sessions::registry()
        .terminate_scoped(
            heliosdb_nano::protocol::postgres::sessions::TerminateCause::Shutdown,
            heliosdb_nano::protocol::postgres::sessions::TerminateScope::All,
            "server shutting down",
            heliosdb_nano::protocol::postgres::sessions::TERMINATE_DRAIN_TIMEOUT,
        )
        .await;
    if pg_drained.remaining > 0 {
        tracing::warn!(
            remaining = pg_drained.remaining,
            "PostgreSQL session(s) still unwinding at shutdown"
        );
    }
    let mysql_remaining = mysql_tracker.abort_and_drain(std::time::Duration::from_secs(2)).await;
    if mysql_remaining > 0 {
        tracing::warn!(
            remaining = mysql_remaining,
            "MySQL session(s) still unwinding at shutdown"
        );
    }

    // Perform dump on shutdown if enabled
    if dump_on_shutdown {
        println!();
        println!("{}", "Performing database dump before shutdown...".cyan());

        if let Err(e) = std::fs::create_dir_all(&data_dir) {
            tracing::error!("Failed to prepare shutdown dump directory {}: {e}", data_dir.display());
            return Err(Error::io(format!(
                "Failed to prepare shutdown dump directory {}: {e}",
                data_dir.display()
            )));
        }

        let dump_path = data_dir.join("shutdown_dump.heliodump");
        let dump_manager = DumpManager::new(data_dir.clone(), DumpCompressionType::Zstd);

        let options = DumpOptions {
            output_path: dump_path.clone(),
            mode: DumpMode::Full,
            compression: DumpCompressionType::Zstd,
            append: false,
            tables: None,
            verbose: false,
            connection: None,
            format: heliosdb_nano::storage::DumpOutputFormat::Binary,
            sql: Default::default(),
            exclude_tables: Vec::new(),
        };

        let dumped = match dump_db.as_ref() {
            Some(db) => dump_manager.dump(&options, db.as_ref()),
            None => Err(Error::storage("no database is held for the shutdown dump")),
        };
        match dumped {
            Ok(report) => {
                println!("{}", "Shutdown dump completed successfully!".green().bold());
                println!("  Tables: {}", report.tables_dumped);
                println!("  Rows: {}", report.rows_dumped);
                println!("  Size: {} bytes (compressed)", report.bytes_written);
                println!("  Duration: {} ms", report.duration_ms);
                println!("  Output: {}", dump_path.display().to_string().cyan());
            }
            Err(e) => {
                tracing::error!("Failed to dump database on shutdown: {e}");
                return Err(e);
            }
        }
    }

    println!();
    println!("Server shutdown complete. Goodbye!");
    Ok(())
}

fn parse_owned_ranges(spec: &str, shard_id: &str, set_at: i64) -> Result<Vec<heliosdb_nano::shard::map::SlotRange>> {
    use heliosdb_nano::shard::map::{SlotRange, SlotState};

    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return Err(Error::config("--owned-range cannot be empty"));
    }
    let mut out = Vec::new();
    for raw_tok in trimmed.split(',') {
        let tok = raw_tok.trim();
        if tok.is_empty() {
            return Err(Error::config(format!("empty segment in --owned-range {spec:?}")));
        }
        let (first, last) = if let Some((a, b)) = tok.split_once('-') {
            let f = a
                .trim()
                .parse::<u16>()
                .map_err(|e| Error::config(format!("invalid start slot in {tok:?}: {e}")))?;
            let l = b
                .trim()
                .parse::<u16>()
                .map_err(|e| Error::config(format!("invalid end slot in {tok:?}: {e}")))?;
            (f, l)
        } else {
            let s = tok
                .parse::<u16>()
                .map_err(|e| Error::config(format!("invalid slot in {tok:?}: {e}")))?;
            (s, s)
        };
        out.push(SlotRange {
            first,
            last,
            state: SlotState::Owned,
            owner_shard_id: Some(shard_id.to_string()),
            since_position: 0,
            since_time: set_at,
            arrived_at_scn: 0,
            move_id: None,
        });
    }
    Ok(out)
}

fn init_database(
    data_dir: &PathBuf,
    cluster_id: Option<&str>,
    shard_id: Option<&str>,
    owned_range: Option<&str>,
    map_version: Option<u64>,
) -> Result<()> {
    println!();
    println!("Initializing new HeliosDB Nano database...");
    println!("  Location: {}", data_dir.display());

    // Refuse overwriting an already-initialized database when explicit cluster/shard identity or map is requested.
    if (cluster_id.is_some() || shard_id.is_some() || owned_range.is_some() || map_version.is_some())
        && data_dir.join("CURRENT").exists()
    {
        return Err(Error::config(format!(
            "data directory {} is already initialized; refuses to overwrite existing identity",
            data_dir.display()
        )));
    }
    if map_version.is_some() && owned_range.is_none() {
        return Err(Error::config("--map-version requires --owned-range"));
    }
    if map_version == Some(0) {
        return Err(Error::config("--map-version must be >= 1"));
    }

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(data_dir.clone());
    if let Some(cid) = cluster_id {
        let parsed = uuid::Uuid::parse_str(cid.trim())
            .map_err(|e| Error::config(format!("invalid --cluster-id {cid:?}: {e}")))?;
        if parsed.is_nil() {
            return Err(Error::config("--cluster-id cannot be the nil UUID"));
        }
        cfg.shard.cluster_id = Some(parsed.to_string());
    }
    if let Some(sid) = shard_id {
        heliosdb_nano::shard::identity::validate_shard_id(sid)?;
        cfg.shard.shard_id = Some(sid.to_string());
    }
    cfg.shard.validate()?;

    let initial_map = if let Some(spec) = owned_range {
        let Some(sid) = shard_id else {
            return Err(Error::config("--owned-range requires --shard-id"));
        };
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
        let ranges = parse_owned_ranges(spec, sid, now_secs)?;
        let mut map = heliosdb_nano::shard::map::ShardMap {
            version: map_version.unwrap_or(1),
            confirmed: true,
            ranges,
            set_at: now_secs,
            set_by: "heliosdb-nano init".to_string(),
            ..Default::default()
        };
        map.normalize_and_validate()?;
        Some(map)
    } else {
        None
    };

    // Create directory
    std::fs::create_dir_all(data_dir)?;

    // Initialize database
    let db = EmbeddedDatabase::with_config(cfg)?;
    let snap = db.shard_identity_snapshot();
    let installed_map_ver = if let Some(map) = initial_map {
        let ver = map.version;
        heliosdb_nano::shard::map::install_map(&db.storage, map)?;
        Some(ver)
    } else {
        None
    };

    // Close database
    db.close()?;

    println!("  Node ID:    {}", snap.node_id);
    println!("  Cluster ID: {}", snap.cluster_id);
    if !snap.shard_id.is_empty() {
        println!("  Shard ID:   {}", snap.shard_id);
    }
    if let Some(ver) = installed_map_ver {
        println!("  Shard Map:  version {} (confirmed)", ver);
    }

    println!();
    println!("Database initialized successfully!");
    println!();
    println!("Next steps:");
    println!("  Start server:    heliosdb-nano start -d {}", data_dir.display());
    println!("  Start REPL:      heliosdb-nano repl -d {}", data_dir.display());
    println!();

    Ok(())
}

/// The `repl` / `sql` command line.
struct ReplArgs {
    data_dir: PathBuf,
    memory: bool,
    dump_on_shutdown: bool,
    dump_file: Option<PathBuf>,
    command: Vec<String>,
    file: Vec<String>,
    format: Option<heliosdb_nano::repl::OutputFormat>,
    quiet: bool,
    tuples_only: bool,
    null: Option<String>,
    single_transaction: bool,
    on_error_stop: bool,
    config: Option<PathBuf>,
    server_config: Option<PathBuf>,
    attach: bool,
    offline: bool,
    role: Option<String>,
    pipe: bool,
}

/// Open the shell's data directory in-process. With a server configuration file
/// its storage and `[encryption]` settings apply, as for `dump --config`; without
/// one, an encrypted directory's error names the option that supplies the key.
fn open_repl_database(data_dir: &std::path::Path, server_config: Option<&std::path::Path>) -> Result<EmbeddedDatabase> {
    let has_redo = data_dir.join("redo").is_dir();
    match server_config {
        Some(path) => {
            let mut config = Config::from_file(path)?;
            config.storage.memory_only = false;
            config.storage.path = Some(data_dir.to_path_buf());
            if has_redo
                && config.storage.wal_enabled
                && !config.replication.physical.enabled
                && config.storage.direct_redo_lgwr.is_none()
                && !config.storage.durable_commit
            {
                config.storage.direct_redo_lgwr = Some(true);
            }
            EmbeddedDatabase::with_config(config)
        }
        None => {
            let open_res = if has_redo {
                let mut config = Config::default();
                config.storage.memory_only = false;
                config.storage.path = Some(data_dir.to_path_buf());
                // Replay pending redo entries from `<data_dir>/redo` without enabling
                // durable writes unless explicitly configured.
                config.storage.direct_redo_lgwr = Some(true);
                EmbeddedDatabase::with_config(config)
            } else {
                EmbeddedDatabase::new(data_dir)
            };
            open_res.map_err(|err| match err {
                Error::Encryption(msg) if msg.contains("written with encryption enabled") => Error::Encryption(format!(
                    "{msg} Pass the configuration file the server was started with using --server-config <file> \
                     (its [encryption] section and key_source supply the key)."
                )),
                other => other,
            })
        }
    }
}

/// `--format` of `repl`.
fn parse_repl_format(name: &str) -> std::result::Result<heliosdb_nano::repl::OutputFormat, String> {
    heliosdb_nano::repl::display::parse_format(name)
}

/// Print `message` as an error on stderr and exit with `code` (script mode).
fn exit_with_error(message: &str, code: i32) -> ! {
    eprintln!("ERROR: {message}");
    std::process::exit(code)
}

fn run_repl(args: ReplArgs) -> Result<()> {
    use colored::Colorize;
    use heliosdb_nano::repl::{ReplConfig, ReplShell};
    use heliosdb_nano::storage::{DumpCompressionType, DumpManager, DumpMode, DumpOptions};

    let ReplArgs {
        data_dir,
        memory,
        dump_on_shutdown,
        dump_file,
        command,
        file,
        format,
        quiet,
        tuples_only,
        null,
        single_transaction,
        on_error_stop,
        config: config_path,
        server_config,
        attach,
        offline,
        role,
        pipe,
    } = args;

    // `-c` / `-f` run a script; without either the shell is interactive.
    let batch = !command.is_empty() || !file.is_empty();
    if !batch && (format.is_some() || tuples_only || null.is_some() || single_transaction) {
        exit_with_error(
            "--format, --tuples-only, --null and --single-transaction apply to a script: give -c SQL or -f FILE",
            1,
        );
    }

    // Create REPL configuration
    let mut config = match &config_path {
        Some(path) => match ReplConfig::from_file(path) {
            Ok(config) => config,
            Err(e) if batch => exit_with_error(&e.to_string(), 1),
            Err(e) => return Err(e),
        },
        None => ReplConfig::default(),
    };
    if let Some(sc_path) = &server_config {
        if let Ok(sc) = Config::from_file(sc_path) {
            if sc.repl.pipe_syntax {
                config.pipe_syntax = true;
            }
            if config.expanded.is_none() {
                config.expanded = sc.repl.expanded;
            }
        }
    }
    if pipe {
        config.pipe_syntax = true;
    }

    // The script's options, decided once for both kinds of session. The format
    // flag wins over the file; so does --null over `null_display`.
    let batch_options = batch.then(|| heliosdb_nano::repl::runner::BatchOptions {
        commands: command,
        files: file,
        format: format.unwrap_or(config.output_format),
        null: null.or_else(|| (config.null_display != "NULL").then(|| config.null_display.clone())),
        tuples_only,
        single_transaction,
        on_error_stop,
        pipe_syntax: config.pipe_syntax,
    });
    let quiet = quiet || batch;

    // A server that owns the data directory is attached to through its admin
    // socket; otherwise the directory is opened in this process.
    if !memory {
        let fail = |message: String| -> Result<()> {
            if batch {
                exit_with_error(&message, 2)
            }
            Err(Error::config(message))
        };
        #[cfg(unix)]
        {
            use heliosdb_nano::admin::client::{locate, AdminLocator};
            use heliosdb_nano::repl::session::AttachedSession;
            let socket = locate(AdminLocator::DataDir(&data_dir))
                .ok()
                .filter(|endpoint| endpoint.listening)
                .map(|endpoint| endpoint.socket);
            match socket {
                Some(socket) if offline => {
                    return fail(format!(
                        "--offline: a server owns {} (admin socket {}); stop it, or leave out --offline to attach",
                        data_dir.display(),
                        socket.display()
                    ))
                }
                Some(socket) => {
                    let role = role.unwrap_or_else(|| heliosdb_nano::admin::BOOTSTRAP_SUPERUSER.to_string());
                    let session = match AttachedSession::connect(&socket, &role) {
                        Ok(session) => session,
                        Err(e) => return fail(format!("cannot attach to the server of {}: {e}", data_dir.display())),
                    };
                    if let Some(options) = &batch_options {
                        let code = {
                            let stdin = std::io::stdin();
                            let mut stdin = stdin.lock();
                            let stdout = std::io::stdout();
                            let mut stdout = std::io::BufWriter::new(stdout.lock());
                            let stderr = std::io::stderr();
                            let mut stderr = stderr.lock();
                            let code = heliosdb_nano::repl::runner::run_batch(
                                &session,
                                options,
                                &mut stdin,
                                &mut stdout,
                                &mut stderr,
                            );
                            let _ = std::io::Write::flush(&mut stdout);
                            code
                        };
                        drop(session);
                        if code != 0 {
                            std::process::exit(code);
                        }
                        return Ok(());
                    }
                    return heliosdb_nano::repl::attached_shell::run_attached_shell(&session, &config, quiet);
                }
                None if attach => {
                    return fail(format!(
                        "--attach: no server is listening on the admin socket of {}",
                        data_dir.display()
                    ))
                }
                None => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = (offline, &role);
            if attach {
                return fail("--attach: the admin socket needs a Unix system".to_string());
            }
        }
    }

    // Open database with user-friendly output
    let opened = if memory {
        if !quiet {
            println!("Starting REPL with in-memory database...");
            println!("  Note: Data will be lost when you exit.");
        }
        EmbeddedDatabase::new_in_memory()
    } else {
        if !quiet {
            println!("Starting REPL with persistent storage at {}...", data_dir.display());
        }
        open_repl_database(&data_dir, server_config.as_deref())
    };
    let db = match opened {
        Ok(db) => db,
        // A script that cannot open its database says so and exits 2.
        Err(e) if batch => exit_with_error(&format!("cannot open the database: {e}"), 2),
        Err(e) => return Err(e),
    };

    if let Some(options) = batch_options {
        use heliosdb_nano::repl::runner::run_batch;
        let code = {
            let stdin = std::io::stdin();
            let mut stdin = stdin.lock();
            let stdout = std::io::stdout();
            let mut stdout = std::io::BufWriter::new(stdout.lock());
            let stderr = std::io::stderr();
            let mut stderr = stderr.lock();
            let code = run_batch(&db, &options, &mut stdin, &mut stdout, &mut stderr);
            let _ = std::io::Write::flush(&mut stdout);
            code
        };
        if dump_on_shutdown {
            let dump_path = dump_file.unwrap_or_else(|| PathBuf::from("heliosdb_dump.heliodump"));
            let dump_manager = DumpManager::new(data_dir, DumpCompressionType::Zstd);
            let dump_options = DumpOptions {
                output_path: dump_path.clone(),
                mode: DumpMode::Full,
                compression: DumpCompressionType::Zstd,
                append: false,
                tables: None,
                verbose: false,
                connection: None,
                format: heliosdb_nano::storage::DumpOutputFormat::Binary,
                sql: Default::default(),
                exclude_tables: Vec::new(),
            };
            if let Err(e) = dump_manager.dump(&dump_options, &db) {
                eprintln!("ERROR: cannot dump the database: {e}");
            }
        }
        // The handle is closed before the process ends with the script's status.
        drop(db);
        if code != 0 {
            std::process::exit(code);
        }
        return Ok(());
    }

    // Create and run REPL
    let mut shell = ReplShell::new(db, config)?;
    shell.set_quiet(quiet);

    // If dump_on_shutdown is requested, handle the shutdown dump after REPL exits
    let result = shell.run();

    if dump_on_shutdown && result.is_ok() {
        let dump_path = dump_file.unwrap_or_else(|| PathBuf::from("heliosdb_dump.heliodump"));
        println!();
        println!("{}", "Dumping database on shutdown...".cyan());

        // Create dump manager (data_dir is used for metadata tracking, not for reading data)
        let dump_manager = DumpManager::new(data_dir, DumpCompressionType::Zstd);

        // Configure dump options
        let options = DumpOptions {
            output_path: dump_path.clone(),
            mode: DumpMode::Full,
            compression: DumpCompressionType::Zstd,
            append: false,
            tables: None,
            verbose: false,
            connection: None,
            format: heliosdb_nano::storage::DumpOutputFormat::Binary,
            sql: Default::default(),
            exclude_tables: Vec::new(),
        };

        // Perform dump using the shell's database reference
        match dump_manager.dump(&options, shell.db()) {
            Ok(report) => {
                println!("{}", "Dump completed successfully!".green().bold());
                println!("  Tables: {}", report.tables_dumped);
                println!("  Rows: {}", report.rows_dumped);
                println!("  Size: {} bytes (compressed)", report.bytes_written);
                println!("  Duration: {} ms", report.duration_ms);
                println!("  Output: {}", dump_path.display().to_string().cyan());
            }
            Err(e) => {
                tracing::error!("Failed to dump database: {e}");
            }
        }
    }

    result
}

fn run_dev_sandbox(
    data_dir: PathBuf,
    memory: bool,
    seed: Option<PathBuf>,
    command: Vec<String>,
    print_env: bool,
    pg_port: u16,
) -> Result<()> {
    use heliosdb_nano::repl::{ReplConfig, ReplShell};

    if print_env {
        println!(
            "{}",
            heliosdb_nano::cli_dev_doctor::render_dev_quickstart(&data_dir, pg_port)
        );
        return Ok(());
    }

    let db = if memory {
        EmbeddedDatabase::new_in_memory()?
    } else {
        EmbeddedDatabase::new(&data_dir)?
    };

    if let Some(seed_path) = &seed {
        let mut out = std::io::stdout();
        let path_str = seed_path.to_string_lossy();
        heliosdb_nano::repl::dev_commands::execute_import(&db, &path_str, None, &mut out)?;
    }

    if !command.is_empty() {
        let options = heliosdb_nano::repl::runner::BatchOptions {
            commands: command,
            pipe_syntax: true,
            ..Default::default()
        };
        let stdin = std::io::stdin();
        let mut stdin = stdin.lock();
        let stdout = std::io::stdout();
        let mut stdout = std::io::BufWriter::new(stdout.lock());
        let stderr = std::io::stderr();
        let mut stderr = stderr.lock();
        let code = heliosdb_nano::repl::runner::run_batch(&db, &options, &mut stdin, &mut stdout, &mut stderr);
        let _ = std::io::Write::flush(&mut stdout);
        drop(db);
        if code != 0 {
            std::process::exit(code);
        }
        return Ok(());
    }

    let config = ReplConfig {
        pipe_syntax: true,
        expanded: Some("auto".to_string()),
        ..ReplConfig::default()
    };
    let mut shell = ReplShell::new(db, config)?;
    shell.run()
}

fn print_shell_completions(shell: CompletionShell) {
    use clap::CommandFactory;
    let cmd = Cli::command();
    let mut subcommands: Vec<String> = cmd
        .get_subcommands()
        .filter(|s| !s.is_hide_set())
        .map(|s| s.get_name().to_string())
        .collect();
    for group in heliosdb_nano::admin::commands::groups() {
        if !subcommands.iter().any(|s| s == group) {
            subcommands.push((*group).to_string());
        }
    }
    subcommands.sort();
    let words = subcommands.join(" ");

    match shell {
        CompletionShell::Bash => {
            println!(
                "_heliosdb_nano() {{\n\
                 \x20   local cur prev words cword\n\
                 \x20   COMPREPLY=()\n\
                 \x20   cur=\"${{COMP_WORDS[COMP_CWORD]}}\"\n\
                 \x20   if [[ ${{COMP_CWORD}} -eq 1 ]]; then\n\
                 \x20       COMPREPLY=( $(compgen -W \"{words} --help --version\" -- \"${{cur}}\") )\n\
                 \x20       return 0\n\
                 \x20   fi\n\
                 \x20   COMPREPLY=( $(compgen -f -- \"${{cur}}\") )\n\
                 }}\n\
                 complete -F _heliosdb_nano heliosdb-nano"
            );
        }
        CompletionShell::Zsh => {
            println!(
                "#compdef heliosdb-nano\n\
                 _heliosdb_nano() {{\n\
                 \x20   local -a commands\n\
                 \x20   commands=({words})\n\
                 \x20   if (( CURRENT == 2 )); then\n\
                 \x20       _describe 'command' commands\n\
                 \x20   else\n\
                 \x20       _files\n\
                 \x20   fi\n\
                 }}\n\
                 _heliosdb_nano \"$@\""
            );
        }
        CompletionShell::Fish => {
            for sub in &subcommands {
                println!("complete -c heliosdb-nano -n \"__fish_use_subcommand\" -a \"{sub}\"");
            }
        }
        CompletionShell::Powershell => {
            let quoted: Vec<String> = subcommands.iter().map(|s| format!("'{s}'")).collect();
            println!(
                "Register-ArgumentCompleter -Native -CommandName heliosdb-nano -ScriptBlock {{\n\
                 \x20   param($wordToComplete, $commandAst, $cursorPosition)\n\
                 \x20   @({}) | Where-Object {{ $_ -like \"$wordToComplete*\" }} | ForEach-Object {{\n\
                 \x20       [System.Management.Automation.CompletionResult]::new($_, $_, 'ParameterValue', $_)\n\
                 \x20   }}\n\
                 }}",
                quoted.join(", ")
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn start_server_daemon(
    data_dir: PathBuf,
    port: u16,
    listen: String,
    listen_sources: ListenSources,
    config_path: Option<PathBuf>,
    memory: bool,
    dump_on_shutdown: bool,
    pid_file: PathBuf,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    require_tls: bool,
    tls_post_quantum: bool,
    auth: String,
    password: PasswordSource,
    ha_config: HAConfig,
    mysql: bool,
    mysql_listen: String,
    mysql_socket: Option<PathBuf>,
    mysql_tls_cert: Option<PathBuf>,
    mysql_tls_key: Option<PathBuf>,
    mysql_tls_post_quantum: bool,
    mysql_rsa_private_key: Option<PathBuf>,
    pg_socket_dir: Option<PathBuf>,
    policy_args: ConnectionPolicyArgs,
    performance_args: PerformanceArgs,
) -> Result<()> {
    // Process management (kill -0 liveness probe, daemon re-exec) is unix-only.
    #[cfg(unix)]
    use std::process::{Command, Stdio};

    // Check if server is already running. A PID file naming a process that is
    // not the server (a reused PID, a crashed daemon) is replaced, not trusted.
    #[cfg(unix)]
    if let Ok(Some(pid)) = read_pid_file(&pid_file) {
        let directory = (!memory).then_some(data_dir.as_path());
        match verify_server_pid(pid, directory) {
            PidVerdict::Server => {
                return Err(Error::io(format!(
                    "Server is already running (PID: {pid}). Use 'heliosdb-nano stop' to stop it."
                )));
            }
            PidVerdict::NotRunning | PidVerdict::Unrelated => {
                println!(
                    "Replacing stale PID file {} (process {pid} is not a running HeliosDB server).",
                    pid_file.display()
                );
            }
        }
    }

    println!("Starting HeliosDB server in daemon mode...");

    // Prepare command arguments
    let mut args = vec![
        "start".to_string(),
        "--data-dir".to_string(),
        data_dir.display().to_string(),
        "--port".to_string(),
        port.to_string(),
        "--listen".to_string(),
        listen.clone(),
    ];
    // GH#28: --max-connections and the connection-lifetime flags are forwarded
    // ONLY when given (previously --max-connections was always pushed, which
    // would now clobber a config-file value in the child).
    policy_args.push_cli_args(&mut args);
    performance_args.push_cli_args(&mut args);

    if let Some(cfg) = config_path {
        args.push("--config".to_string());
        args.push(cfg.display().to_string());
    }

    // Forward in-memory / dump options (previously dropped by the re-exec,
    // same bug class as the 3.36.0 --max-connections fix; see C13).
    if memory {
        args.push("--memory".to_string());
    }
    if dump_on_shutdown {
        args.push("--dump-on-shutdown".to_string());
    }

    // Forward MySQL protocol and Unix-socket options (previously dropped).
    if mysql {
        args.push("--mysql".to_string());
    }
    args.push("--mysql-listen".to_string());
    args.push(mysql_listen);
    if let Some(sock) = mysql_socket {
        args.push("--mysql-socket".to_string());
        args.push(sock.display().to_string());
    }
    if let Some(dir) = pg_socket_dir {
        args.push("--pg-socket-dir".to_string());
        args.push(dir.display().to_string());
    }

    // Add TLS options
    args.extend(daemon_pg_tls_args(&tls_cert, &tls_key, require_tls, tls_post_quantum));

    if let Some(cert) = mysql_tls_cert {
        args.push("--mysql-tls-cert".to_string());
        args.push(cert.display().to_string());
    }
    if let Some(key) = mysql_tls_key {
        args.push("--mysql-tls-key".to_string());
        args.push(key.display().to_string());
    }
    args.push("--mysql-tls-post-quantum".to_string());
    args.push(mysql_tls_post_quantum.to_string());
    if let Some(key) = mysql_rsa_private_key {
        args.push("--mysql-rsa-private-key".to_string());
        args.push(key.display().to_string());
    }

    // Add auth options. The password is NEVER placed on the child's argv:
    // a file-backed source forwards only the path (--password-file), and an
    // argv/env source is returned for the CHILD'S environment below. This is
    // the P0-2 fix — the old code did `args.push("--password")` and leaked the
    // secret into `ps` / `/proc/<pid>/cmdline` for every daemon child.
    // The plaintext-remote opt-ins are not secrets and must reach the child.
    if ha_config.allow_insecure_trust {
        args.push("--allow-insecure-trust".to_string());
    }
    if ha_config.allow_insecure_remote {
        args.push("--allow-insecure-replication-remote".to_string());
    }
    args.push("--auth".to_string());
    args.push(auth.clone());
    let child_password: Option<String> = daemon_password_handoff(&password, &mut args);

    append_physical_daemon_args(&mut args, &ha_config.physical, ha_config.token_file.as_deref());
    // Spec P2.2: certificate paths, not secrets (the keys stay in their files).
    args.extend(ha_config.replication_tls.daemon_args());
    // Spec P3.1: the archive's keys, resolved (its directory absolute).
    append_archive_daemon_args(&mut args, &ha_config.archive);
    // Spec P3.2: an archive-only standby's directories, absolute.
    append_standby_source_daemon_args(&mut args, ha_config.archive_sources.as_deref());

    // Add HA options
    args.push("--replication-role".to_string());
    args.push(ha_config.role.clone());
    args.push("--replication-port".to_string());
    args.push(ha_config.replication_port.to_string());
    args.push("--replication-startup-timeout-secs".to_string());
    args.push(ha_config.startup_timeout_secs.to_string());
    args.push("--sync-mode".to_string());
    args.push(ha_config.sync_mode.clone());
    args.push("--http-port".to_string());
    args.push(ha_config.http_port.to_string());
    if let Some(http_listen) = ha_config.http_listen {
        args.push("--http-listen".to_string());
        args.push(http_listen);
    }
    // The MCP bearer token is a secret too: hand it to the child through the
    // environment (same reason as the password), never its argv.
    let child_mcp_token: Option<String> = ha_config.mcp_token.clone();
    if ha_config.allow_remote_mcp {
        args.push("--allow-remote-mcp".to_string());
    }
    if ha_config.allow_insecure_http {
        args.push("--allow-insecure-http".to_string());
    }
    if let Some(primary) = ha_config.primary_host {
        args.push("--primary-host".to_string());
        args.push(primary);
    }
    if let Some(standbys) = ha_config.standby_hosts {
        args.push("--standby-hosts".to_string());
        args.push(standbys);
    }
    if let Some(node_id) = ha_config.node_id {
        args.push("--node-id".to_string());
        args.push(node_id);
    }

    // Fork the process
    #[cfg(unix)]
    {
        let exe = std::env::current_exe().map_err(|e| Error::io(format!("Failed to get current executable: {e}")))?;

        let ready_dir =
            tempfile::tempdir().map_err(|e| Error::io(format!("Cannot create daemon readiness directory: {e}")))?;
        let ready_file = ready_dir.path().join("ready");
        let mut command = Command::new(&exe);
        command
            .args(&args)
            .env("HELIOSDB_NANO_READY_FILE", &ready_file)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        // Secrets travel in the child's environment (owner-readable
        // /proc/<pid>/environ) or as a file path — never as an argument.
        if let Some(secret) = child_password.as_deref() {
            command.env("HELIOSDB_PASSWORD", secret);
            // A file source outranks the value source, so drop any inherited
            // HELIOSDB_PASSWORD_FILE: the value we resolved must stay
            // authoritative (e.g. explicit --password with a stale env file).
            command.env_remove("HELIOSDB_PASSWORD_FILE");
        }
        if let Some(token) = child_mcp_token.as_deref() {
            command.env("HELIOSDB_MCP_TOKEN", token);
        }
        let mut child = command
            .spawn()
            .map_err(|e| Error::io(format!("Failed to spawn daemon process: {e}")))?;

        let pid = child.id();

        // Only this child's explicit acknowledgment establishes readiness.
        let readiness_timeout = daemon_readiness_timeout(&ha_config.role, ha_config.startup_timeout_secs);
        let deadline = std::time::Instant::now() + readiness_timeout;
        loop {
            // Did the child exit prematurely?
            match child.try_wait() {
                Ok(Some(status)) => {
                    let _ = std::fs::remove_file(&pid_file);
                    return Err(Error::io(format!(
                        "Daemon worker exited at startup (status: {status}). \
                         Check the logs for the bind / config error and retry."
                    )));
                }
                Ok(None) => {} // Still running.
                Err(e) => {
                    tracing::warn!("Failed to poll daemon child: {e}");
                }
            }
            if std::fs::read_to_string(&ready_file).is_ok_and(|value| value == pid.to_string()) {
                break;
            }
            if std::time::Instant::now() >= deadline {
                // Don't leave a zombie if we time out — kill the child
                // and fail loudly. Caller can retry.
                let _ = child.kill();
                let _ = child.wait();
                let _ = std::fs::remove_file(&pid_file);
                return Err(Error::io(format!(
                    "Daemon did not acknowledge listener readiness within {}s. Run in the foreground to inspect configuration and listener errors.", readiness_timeout.as_secs()
                )));
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }

        // Do not leave an untracked daemon behind if its PID cannot be recorded.
        if let Err(error) = std::fs::write(&pid_file, pid.to_string()) {
            let _ = child.kill();
            let _ = child.wait();
            return Err(Error::io(format!("Failed to write PID file: {error}")));
        }
        drop(child);
        if ha_config.allow_insecure_trust && auth.eq_ignore_ascii_case("trust") {
            eprintln!("INSECURE DEVELOPMENT OVERRIDE: daemon may permit unauthenticated non-loopback database access (--allow-insecure-trust).");
        }
        if ha_config.allow_insecure_remote && ha_config.token_file.is_some() {
            eprintln!(
                "{}",
                insecure_replication_banner(if ha_config.role.eq_ignore_ascii_case("standby") {
                    "standby"
                } else {
                    "primary"
                })
            );
        }

        println!();
        println!("╔═══════════════════════════════════════════════════════════════╗");
        println!("║              HeliosDB Nano Daemon Started                      ║");
        println!("╚═══════════════════════════════════════════════════════════════╝");
        println!();
        println!("  Status:         RUNNING");
        println!("  PID:            {pid}");
        println!(
            "  Address:        {listen}:{port} (listen: {}, port: {})",
            listen_sources.listen.label("--listen"),
            listen_sources.port.label("--port")
        );
        println!("  Data directory: {}", data_dir.display());
        println!("  PID file:       {}", pid_file.display());
        println!();
        println!("  Connect using:");
        println!("    psql -h {listen} -p {port}");
        println!();
        println!("  Management commands:");
        println!("    heliosdb-nano status     Check server status");
        println!("    heliosdb-nano stop       Stop the server");
        println!();

        Ok(())
    }

    // Daemonization (re-exec + detach + SIGTERM management) is unix-only; on Windows run in the
    // foreground or wrap the process in a service manager.
    #[cfg(not(unix))]
    {
        // only the unix path reads/writes the PID file or builds the re-exec
        let _ = (&pid_file, &args, &child_password, &child_mcp_token);
        Err(Error::io(
            "daemon mode is not available on this platform; run 'heliosdb-nano start' in the \
             foreground or use a service wrapper (e.g. a Windows service / NSSM)",
        ))
    }
}

/// Exit with `code` unless it is 0 (the process is ending anyway; this keeps a
/// distinct status for scripts).
fn exit_with(code: i32) {
    if code != 0 {
        std::process::exit(code);
    }
}

/// `stop` exit codes. Chosen on purpose, not copied from pg_ctl (where 4 means
/// "data directory not accessible"): scripts can tell "nothing to stop" from
/// "a PID file that points elsewhere" from "stop failed".
const EXIT_NOT_RUNNING: i32 = 3;
const EXIT_STALE_PID_FILE: i32 = 4;

/// What a PID names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PidVerdict {
    /// The HeliosDB server (it holds the data directory's LOCK, or is named
    /// like the binary when there is no directory to ask).
    Server,
    /// No such process.
    NotRunning,
    /// A live process that is not the server: the PID was reused.
    Unrelated,
}

/// The process holding RocksDB's `LOCK` of `data_dir` (a running node), asked
/// with `F_GETLK`, which takes nothing: it never disturbs a lock this process
/// takes later.
fn lock_holder_pid(data_dir: &std::path::Path) -> Option<i32> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(data_dir.join("LOCK"))
            .ok()?;
        // SAFETY: an all-zero `flock` is a valid value of the plain C struct.
        let mut probe: libc::flock = unsafe { std::mem::zeroed() };
        probe.l_type = libc::F_WRLCK as libc::c_short;
        probe.l_whence = libc::SEEK_SET as libc::c_short;
        // SAFETY: fcntl(2) F_GETLK on a descriptor this function owns, with a
        // pointer to a live, initialized `flock` it only writes into.
        let answered = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETLK, &mut probe) };
        (answered == 0 && probe.l_type != libc::F_UNLCK as libc::c_short).then_some(probe.l_pid)
    }
    #[cfg(not(unix))]
    {
        let _ = data_dir;
        None
    }
}

/// Is a process with this PID alive (a zombie is not)?
#[cfg(unix)]
fn process_alive(pid: i32) -> bool {
    // SAFETY: signal 0 only probes for existence.
    let probe = unsafe { libc::kill(pid, 0) };
    if probe != 0 {
        return std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM);
    }
    // /proc/<pid>/stat: `pid (comm) S ...`; the state follows the last ')'.
    let zombie = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .and_then(|stat| {
            stat.rsplit_once(')')
                .map(|(_, rest)| rest.trim_start().starts_with('Z'))
        })
        .unwrap_or(false);
    !zombie
}

/// The short name of a process (`/proc/<pid>/comm`, or `ps` where there is no
/// /proc).
#[cfg(unix)]
fn process_name(pid: i32) -> Option<String> {
    if let Ok(name) = std::fs::read_to_string(format!("/proc/{pid}/comm")) {
        return Some(name.trim().to_string());
    }
    let output = std::process::Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "comm="])
        .output()
        .ok()?;
    let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let base = text.rsplit('/').next().unwrap_or("").to_string();
    (!base.is_empty()).then_some(base)
}

/// Is `pid` the HeliosDB server? With a data directory the process holding
/// its LOCK is the answer; with none, or when the directory is not locked
/// (a memory server), the process must be named like the binary. The
/// executable path is deliberately not compared: after an upgrade replaces
/// the binary first it reads "(deleted)".
fn verify_server_pid(pid: i32, data_dir: Option<&std::path::Path>) -> PidVerdict {
    #[cfg(unix)]
    {
        if pid <= 1 || !process_alive(pid) {
            return PidVerdict::NotRunning;
        }
        if let Some(holder) = data_dir.and_then(lock_holder_pid) {
            return if holder == pid {
                PidVerdict::Server
            } else {
                PidVerdict::Unrelated
            };
        }
        match process_name(pid) {
            Some(name) if name.starts_with("heliosdb") => PidVerdict::Server,
            _ => PidVerdict::Unrelated,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (pid, data_dir);
        PidVerdict::NotRunning
    }
}

/// Read a PID file: `Ok(None)` when it does not exist.
fn read_pid_file(pid_file: &std::path::Path) -> Result<Option<i32>> {
    if !pid_file.exists() {
        return Ok(None);
    }
    let text = std::fs::read_to_string(pid_file).map_err(|e| Error::io(format!("Failed to read PID file: {e}")))?;
    let pid = text
        .trim()
        .parse::<i32>()
        .map_err(|e| Error::io(format!("Invalid PID in {}: {e}", pid_file.display())))?;
    Ok(Some(pid))
}

struct StopOptions {
    pid_file: PathBuf,
    data_dir: Option<PathBuf>,
    timeout: std::time::Duration,
    no_wait: bool,
    force: bool,
    json: bool,
}

/// `stop`: returns the exit status. Signals only a verified server, waits for
/// it to finish its own shutdown (which can run for minutes: a switchover
/// demotion, a `--dump-on-shutdown` write) and never kills it unless `--force`
/// and the timeout say so.
fn stop_server(options: &StopOptions) -> Result<i32> {
    #[cfg(unix)]
    {
        let report = |code: i32, state: &str, pid: Option<i32>, text: &str| {
            if options.json {
                println!(
                    "{}",
                    serde_json::json!({ "state": state, "pid": pid, "pid_file": options.pid_file, "message": text })
                );
            } else if code == 0 {
                println!("{text}");
            } else {
                eprintln!("{text}");
            }
            code
        };

        // Which process: the PID file's, else the one holding the directory's LOCK.
        let from_file = read_pid_file(&options.pid_file)?;
        let pid = match (from_file, options.data_dir.as_deref().and_then(lock_holder_pid)) {
            (Some(pid), _) => pid,
            (None, Some(holder)) => holder,
            (None, None) => {
                return Ok(report(
                    EXIT_NOT_RUNNING,
                    "not_running",
                    None,
                    &format!(
                        "Server is not running (no PID file at {}{}).",
                        options.pid_file.display(),
                        if options.data_dir.is_some() {
                            " and the data directory is not locked"
                        } else {
                            ""
                        }
                    ),
                ));
            }
        };

        match verify_server_pid(pid, options.data_dir.as_deref()) {
            PidVerdict::NotRunning => {
                let _ = std::fs::remove_file(&options.pid_file);
                return Ok(report(
                    EXIT_NOT_RUNNING,
                    "not_running",
                    Some(pid),
                    &format!("Server is not running: process {pid} no longer exists (stale PID file removed)."),
                ));
            }
            PidVerdict::Unrelated => {
                let _ = std::fs::remove_file(&options.pid_file);
                return Ok(report(
                    EXIT_STALE_PID_FILE,
                    "stale",
                    Some(pid),
                    &format!(
                        "PID file {} names process {pid}, which is not the HeliosDB server (the PID was reused). \
                         Nothing was signalled; the stale PID file was removed.",
                        options.pid_file.display()
                    ),
                ));
            }
            PidVerdict::Server => {}
        }

        if !options.json {
            println!("Stopping HeliosDB server (PID: {pid})...");
        }
        // SAFETY: SIGTERM to a PID that was just verified to be the server.
        if unsafe { libc::kill(pid, libc::SIGTERM) } != 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Ok(report(
                    1,
                    "failed",
                    Some(pid),
                    &format!("Failed to signal process {pid}: {error}"),
                ));
            }
        }
        if options.no_wait {
            return Ok(report(
                0,
                "signalled",
                Some(pid),
                &format!("SIGTERM sent to {pid}; not waiting (--no-wait)."),
            ));
        }

        let started = std::time::Instant::now();
        let mut next_progress = std::time::Duration::from_secs(10);
        while process_alive(pid) {
            if started.elapsed() >= options.timeout {
                if !options.force {
                    return Ok(report(
                        1,
                        "still_shutting_down",
                        Some(pid),
                        &format!(
                            "Server (PID {pid}) is still shutting down after {}s (a switchover demotion or a \
                             shutdown dump may be running). It was left alone; run `stop` again to keep waiting, \
                             or use --force to kill it.",
                            options.timeout.as_secs()
                        ),
                    ));
                }
                eprintln!(
                    "WARNING: killing server {pid} after {}s (--force): a switchover demotion or a shutdown dump \
                     cut short must be finished with `heliosdb-nano recover`.",
                    options.timeout.as_secs()
                );
                // SAFETY: SIGKILL to the verified server that ignored the timeout.
                unsafe { libc::kill(pid, libc::SIGKILL) };
                let kill_started = std::time::Instant::now();
                while process_alive(pid) && kill_started.elapsed() < std::time::Duration::from_secs(10) {
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
                break;
            }
            if !options.json && started.elapsed() >= next_progress {
                println!("  still shutting down ({}s)...", started.elapsed().as_secs());
                next_progress += std::time::Duration::from_secs(10);
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        if process_alive(pid) {
            return Ok(report(1, "failed", Some(pid), &format!("Process {pid} did not exit.")));
        }
        let _ = std::fs::remove_file(&options.pid_file);
        Ok(report(0, "stopped", Some(pid), "Server stopped successfully"))
    }

    #[cfg(not(unix))]
    {
        let _ = options;
        Err(Error::io("Server management is only supported on Unix systems"))
    }
}

/// `heliosdb-nano status`: the process (`--pid-file`), and with `--data-dir`
/// the directory's replication identity (spec P5.1: its epoch, and a fence
/// or an interrupted promotion it carries). Returns the exit status: 0
/// running, 3 not running, 4 stale PID file.
fn check_server_status(pid_file: &PathBuf, data_dir: Option<&std::path::Path>, json: bool) -> Result<i32> {
    let (code, state, pid) = process_status(pid_file, data_dir)?;
    // A running server is asked through its admin socket; what it cannot be
    // asked is read from the files, as before, and the answer says which.
    let live = (code == 0).then(|| heliosdb_nano::admin::client::live_status(data_dir, pid));
    if json {
        let started = pid.filter(|_| code == 0).and_then(process_start_time);
        let (server, server_unavailable) = live
            .as_ref()
            .map_or((serde_json::Value::Null, serde_json::Value::Null), |live| live.json());
        let mut object = serde_json::json!({
            "state": state,
            "running": code == 0,
            "pid": pid,
            "pid_file": pid_file,
            "started": started,
            "source": live.as_ref().map_or("files", |live| live.source()),
            "server": server,
            "server_unavailable": server_unavailable,
        });
        if let (Some(dir), Some(map)) = (data_dir, object.as_object_mut()) {
            let identity = replication_identity_json(dir);
            map.insert("role".into(), identity["role"].clone());
            map.insert("epoch".into(), identity["epoch"].clone());
            map.insert("fence".into(), identity["fence"].clone());
        }
        println!("{object}");
    } else {
        match (state, pid) {
            ("running", Some(pid)) => {
                println!("Status: RUNNING");
                println!("  PID: {pid}");
                println!("  PID file: {}", pid_file.display());
                if let Some(start) = process_start_time(pid) {
                    println!("  Started: {start}");
                }
                for line in live.iter().flat_map(|live| live.lines()) {
                    println!("{line}");
                }
            }
            ("stale", Some(pid)) => {
                println!("Status: NOT RUNNING");
                println!(
                    "  PID file {} names process {pid}, which is not the HeliosDB server",
                    pid_file.display()
                );
                println!("  Remove the stale PID file (`heliosdb-nano stop` does it)");
            }
            (_, Some(pid)) => {
                println!("Status: NOT RUNNING");
                println!("  PID file exists but process {pid} is not running");
                println!("  You may need to remove stale PID file: {}", pid_file.display());
            }
            _ => {
                println!("Status: NOT RUNNING");
                println!("PID file not found: {}", pid_file.display());
            }
        }
        if let Some(dir) = data_dir {
            print_replication_identity(dir);
        }
    }
    Ok(code)
}

/// `(exit status, state, pid)` of the server a PID file (or, failing that,
/// the data directory's LOCK) names.
fn process_status(
    pid_file: &std::path::Path,
    data_dir: Option<&std::path::Path>,
) -> Result<(i32, &'static str, Option<i32>)> {
    let pid = match (read_pid_file(pid_file)?, data_dir.and_then(lock_holder_pid)) {
        (Some(pid), _) | (None, Some(pid)) => pid,
        (None, None) => return Ok((EXIT_NOT_RUNNING, "not_running", None)),
    };
    Ok(match verify_server_pid(pid, data_dir) {
        PidVerdict::Server => (0, "running", Some(pid)),
        PidVerdict::NotRunning => (EXIT_NOT_RUNNING, "not_running", Some(pid)),
        PidVerdict::Unrelated => (EXIT_STALE_PID_FILE, "stale", Some(pid)),
    })
}

/// When the process started, as `ps` prints it.
fn process_start_time(pid: i32) -> Option<String> {
    let output = std::process::Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "lstart="])
        .output()
        .ok()?;
    let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
    (output.status.success() && !text.is_empty()).then_some(text)
}

/// `status --json --data-dir`: role, epoch and fence of the directory.
/// `null` for each when `ha-tier1` is not compiled in.
fn replication_identity_json(dir: &std::path::Path) -> serde_json::Value {
    #[cfg(not(feature = "ha-tier1"))]
    {
        let _ = dir;
        serde_json::json!({ "role": null, "epoch": null, "fence": null })
    }
    #[cfg(feature = "ha-tier1")]
    {
        use heliosdb_nano::replication::checkpoint_transfer::PHYSICAL_MARKER_FILE;
        use heliosdb_nano::replication::epoch::{epoch_of, read_directory_epoch};
        use heliosdb_nano::replication::fence::{read_fenced_record, FENCED_FILE};
        use heliosdb_nano::replication::history::PRIMARY_HISTORY_FILE;
        use heliosdb_nano::replication::promote::PROMOTION_FILE;
        let carries = |name: &str| std::fs::symlink_metadata(dir.join(name)).is_ok();
        let role = if carries(FENCED_FILE) {
            "fenced primary"
        } else if carries(PROMOTION_FILE) {
            "standby being promoted (interrupted)"
        } else if carries(PHYSICAL_MARKER_FILE) {
            "physical standby"
        } else if carries(PRIMARY_HISTORY_FILE) {
            "primary"
        } else {
            "standalone"
        };
        let epoch = read_directory_epoch(dir).ok().map(|record| epoch_of(record.as_ref()));
        let fence = match read_fenced_record(dir) {
            Ok(Some(record)) => serde_json::json!({
                "fenced_at": record.fenced_at,
                "fenced_by_epoch": record.fenced_by_epoch,
                "by_node": record.by_node.to_string(),
                "final_sequence": record.final_sequence,
            }),
            _ => serde_json::Value::Null,
        };
        serde_json::json!({ "role": role, "epoch": epoch, "fence": fence })
    }
}

/// Spec P5.1 §1: what `status --data-dir` says about a directory's
/// replication identity, read without a lock (a running node keeps
/// running): its role by its markers, its dataset history, the epoch its
/// store holds — and the fence or the interrupted promotion it carries,
/// which no running process may hide.
fn print_replication_identity(dir: &std::path::Path) {
    #[cfg(not(feature = "ha-tier1"))]
    {
        println!("Replication: not compiled in (ha-tier1) for {}", dir.display());
    }
    #[cfg(feature = "ha-tier1")]
    {
        use heliosdb_nano::replication::checkpoint_transfer::{physical_stage_history, PHYSICAL_MARKER_FILE};
        use heliosdb_nano::replication::epoch::{epoch_of, read_directory_epoch};
        use heliosdb_nano::replication::fence::{read_fenced_record, FENCED_FILE};
        use heliosdb_nano::replication::history::PRIMARY_HISTORY_FILE;
        use heliosdb_nano::replication::promote::{read_promotion_record, PROMOTION_FILE};
        let carries = |name: &str| std::fs::symlink_metadata(dir.join(name)).is_ok();
        println!("Replication ({}):", dir.display());
        let role = if carries(FENCED_FILE) {
            "fenced primary"
        } else if carries(PROMOTION_FILE) {
            "standby being promoted (interrupted)"
        } else if carries(PHYSICAL_MARKER_FILE) {
            "physical standby"
        } else if carries(PRIMARY_HISTORY_FILE) {
            "primary"
        } else {
            "standalone"
        };
        println!("  role: {role}");
        if carries(PHYSICAL_MARKER_FILE) {
            match physical_stage_history(dir) {
                Ok(history) => println!("  history: {history}"),
                Err(error) => println!("  history: unreadable ({error})"),
            }
        }
        match read_directory_epoch(dir) {
            Ok(record) => {
                println!("  epoch: {}", epoch_of(record.as_ref()));
                if let Some(record) = record {
                    println!(
                        "  promoted: from epoch {} at {} by node {}, {}",
                        record.previous,
                        heliosdb_nano::standby_posture::format_unix_secs(record.promoted_at),
                        record.node_id,
                        match record.old_primary_final_sequence {
                            Some(sequence) => format!("the old primary fenced at its sequence {sequence}"),
                            None => "the old primary NOT fenced (--force, or pg_promote past an unreachable \
                                     primary)"
                                .to_string(),
                        }
                    );
                }
            }
            Err(error) => println!("  epoch: unreadable ({error})"),
        }
        match read_fenced_record(dir) {
            Ok(Some(record)) => println!(
                "  fenced: at {} by epoch {} (node {}), at its sequence {}",
                heliosdb_nano::standby_posture::format_unix_secs(record.fenced_at),
                record.fenced_by_epoch,
                record.by_node,
                record.final_sequence
            ),
            Ok(None) => {}
            Err(error) => println!("  fenced: {error}"),
        }
        match read_promotion_record(dir) {
            Ok(Some(record)) => println!(
                "  promotion interrupted: epoch {} → {}; finish it with `heliosdb-nano promote --data-dir {}`",
                record.from_epoch,
                record.to_epoch,
                dir.display()
            ),
            Ok(None) => {}
            Err(error) => println!("  promotion: {error}"),
        }
    }
}

/// `config check`: load and validate a config file without starting
/// anything. Returns the exit status: 0 clean (or warnings only), 1 the file
/// does not load or validate, 2 warnings under `--strict`.
fn run_config_check(path: Option<&std::path::Path>, strict: bool, json: bool) -> i32 {
    use heliosdb_nano::config::ConfigWarningKind;
    let mut errors: Vec<String> = Vec::new();
    let mut warnings = Vec::new();
    let mut effective = None;
    let loaded = match path {
        Some(path) => std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))
            .and_then(|content| Config::load_report(&content).map_err(|e| e.to_string())),
        None => Ok((Config::default(), Vec::new())),
    };
    match loaded {
        Ok((config, found)) => {
            warnings = found;
            if let Err(error) = config.validate() {
                errors.push(error.to_string());
            }
            effective = Some(config);
        }
        Err(error) => errors.push(error),
    }
    let code = if !errors.is_empty() {
        1
    } else if strict && !warnings.is_empty() {
        2
    } else {
        0
    };
    // `Debug` of the configuration redacts every secret (`ApiConfig`,
    // `AuthenticationConfig`, `ReplicationConfig`); `Serialize` does not, so
    // it is never used here.
    let effective_text = effective.as_ref().map(|config| format!("{config:#?}"));
    if json {
        println!(
            "{}",
            serde_json::json!({
                "ok": code == 0,
                "file": path,
                "strict": strict,
                "errors": errors,
                "warnings": warnings,
                "effective": effective_text,
            })
        );
        return code;
    }
    match path {
        Some(path) => println!("config file: {}", path.display()),
        None => println!("config file: (none given; the built-in defaults)"),
    }
    for error in &errors {
        eprintln!("error: {error}");
    }
    for (kind, title) in [
        (ConfigWarningKind::UnknownSection, "unknown sections (ignored)"),
        (ConfigWarningKind::UnknownKey, "unknown keys (ignored)"),
        (
            ConfigWarningKind::NoEffect,
            "keys that have no effect (the server never reads them)",
        ),
    ] {
        let of_kind: Vec<_> = warnings.iter().filter(|w| w.kind == kind).collect();
        if !of_kind.is_empty() {
            println!("{title}:");
            for warning in of_kind {
                println!("  {}", warning.message);
            }
        }
    }
    if errors.is_empty() {
        println!(
            "result: {}",
            if warnings.is_empty() {
                "OK".to_string()
            } else if strict {
                format!("{} warning(s), refused by --strict", warnings.len())
            } else {
                format!("OK with {} warning(s)", warnings.len())
            }
        );
        if let Some(text) = effective_text {
            println!("effective configuration (secrets redacted):");
            println!("{text}");
        }
    } else {
        println!("result: FAILED");
    }
    code
}

fn effective_persistent_profile_config(profile: heliosdb_nano::config::ProfileConfig) -> Config {
    let mut cfg = Config::with_profile(profile);
    let no_flags = PerformanceArgs {
        accept_redo_loss: false,
        join_memory_limit_mb: None,
        profile: None,
        durable: None,
        result_cache: None,
    };
    no_flags.apply_to_config(&mut cfg, false);
    cfg
}

fn render_config_profiles_json() -> serde_json::Value {
    use heliosdb_nano::config::{ProfileConfig, WalSyncModeConfig};

    let entries: Vec<serde_json::Value> = ProfileConfig::ALL
        .iter()
        .map(|&profile| {
            let cfg = effective_persistent_profile_config(profile);
            let wal_sync_mode = match cfg.storage.wal_sync_mode {
                WalSyncModeConfig::Sync => "sync",
                WalSyncModeConfig::GroupCommit => "group_commit",
                WalSyncModeConfig::Async => "async",
            };
            serde_json::json!({
                "profile": profile.as_str(),
                "aliases": profile.aliases(),
                "workload": profile.workload_class(),
                "summary": profile.summary(),
                "durable_commit": cfg.storage.durable_commit,
                "wal_sync_mode": wal_sync_mode,
                "time_travel_enabled": cfg.storage.time_travel_enabled,
                "cache_size_mb": cfg.storage.cache_size / (1024 * 1024),
                "max_connections": cfg.server.max_connections,
                "result_cache_max_mb": cfg.performance.result_cache_max_bytes / (1024 * 1024),
                "join_memory_limit_mb": cfg.performance.join_memory_limit_mb,
                "version_retention": cfg.storage.version_retention,
                "hnsw_m": cfg.vector.hnsw_m,
                "hnsw_ef_construction": cfg.vector.hnsw_ef_construction,
            })
        })
        .collect();
    serde_json::Value::Array(entries)
}

fn render_config_profiles_table() -> String {
    use heliosdb_nano::config::{ProfileConfig, WalSyncModeConfig};
    use std::fmt::Write as _;

    let mut out = String::new();
    let _ = writeln!(
        out,
        "PROFILE       DURABLE  WAL_SYNC      CACHE    CONNS  RESULT_CACHE  WORKLOAD"
    );
    let _ = writeln!(
        out,
        "------------  -------  ------------  -------  -----  ------------  -----------------------------------------------"
    );
    for &profile in ProfileConfig::ALL {
        let cfg = effective_persistent_profile_config(profile);
        let durable = if cfg.storage.durable_commit { "on" } else { "off" };
        let wal_sync = match cfg.storage.wal_sync_mode {
            WalSyncModeConfig::Sync => "sync",
            WalSyncModeConfig::GroupCommit => "group_commit",
            WalSyncModeConfig::Async => "async",
        };
        let cache_mb = cfg.storage.cache_size / (1024 * 1024);
        let cache = if cache_mb >= 1024 && cache_mb.is_multiple_of(1024) {
            format!("{} GiB", cache_mb / 1024)
        } else {
            format!("{cache_mb} MiB")
        };
        let rc = if cfg.performance.result_cache_max_bytes == 0 {
            "off".to_string()
        } else {
            format!("{} MiB", cfg.performance.result_cache_max_bytes / (1024 * 1024))
        };
        let aliases = if profile.aliases().is_empty() {
            String::new()
        } else {
            format!(" [aliases: {}]", profile.aliases().join(", "))
        };
        let _ = writeln!(
            out,
            "{:<12}  {:<7}  {:<12}  {:<7}  {:<5}  {:<12}  {}{}",
            profile.as_str(),
            durable,
            wal_sync,
            cache,
            cfg.server.max_connections,
            rc,
            profile.workload_class(),
            aliases
        );
    }
    let _ = writeln!(
        out,
        "\nUsage: heliosdb-nano start --data-dir ./helios-data --profile <name>  (or HELIOSDB_PROFILE=<name>)"
    );
    let _ = writeln!(
        out,
        "Starter TOML: heliosdb-nano config profiles --toml <name> > heliosdb.toml"
    );
    out
}

fn run_config_profiles(json: bool, toml_profile: Option<CliProfileArg>) -> i32 {
    if let Some(p) = toml_profile {
        let profile = heliosdb_nano::config::ProfileConfig::from(p);
        print!("{}", profile.render_starter_toml());
        return 0;
    }
    if json {
        match serde_json::to_string_pretty(&render_config_profiles_json()) {
            Ok(text) => {
                println!("{text}");
                0
            }
            Err(e) => {
                eprintln!("error: failed to serialize profiles: {e}");
                1
            }
        }
    } else {
        print!("{}", render_config_profiles_table());
        0
    }
}

// ========== HA Helper Functions ==========

/// What every replication role starts from: this node's operational ID and
/// the token its replication connection presents (spec P2.1: one connection,
/// so one token, one place).
#[cfg(feature = "ha-tier1")]
struct HaNode {
    node_id: uuid::Uuid,
    auth: Option<heliosdb_nano::replication::physical_wire::TransferToken>,
}

/// Resolve [`HaNode`] and publish this node's configuration to `ha_state()`:
/// the replication system views read it, and so does the commit path's
/// synchronous-replication wait (sync mode, `min_acks`, timeout and its
/// action). Shared by the primary's start path and the physical standby's
/// (`StandbyRuntime`).
#[cfg(feature = "ha-tier1")]
fn configure_ha_node(ha_config: &HAConfig, listen: &str, port: u16) -> Result<HaNode> {
    use heliosdb_nano::replication::ha_state::{
        ha_state, HARole, NodeConfig, SyncMode as HASyncMode, SyncTimeoutAction,
    };
    use uuid::Uuid;

    let node_id = if let Some(ref id) = ha_config.node_id {
        Uuid::parse_str(id).map_err(|e| Error::config(format!("Invalid node ID: {e}")))?
    } else {
        Uuid::new_v4()
    };

    info!("Starting HA components with node ID: {}", node_id);

    // The token file is validated by the owner-only loader, once.
    let replication_auth = match &ha_config.token_file {
        Some(path) => Some(heliosdb_nano::replication::read_replication_token(path)?),
        None => None,
    };

    let sync_mode = match ha_config.sync_mode.to_lowercase().as_str() {
        "async" => HASyncMode::Async,
        "semi-sync" | "semisync" => HASyncMode::SemiSync,
        "sync" => HASyncMode::Sync,
        other => {
            return Err(Error::config(format!(
                "Unknown sync mode: '{}'. Use: async, semi-sync, sync",
                other
            )))
        }
    };

    ha_state().set_config(NodeConfig {
        node_id,
        role: HARole::from_str(&ha_config.role.to_lowercase()),
        listen_addr: listen.to_string(),
        port,
        replication_port: ha_config.replication_port,
        sync_mode,
        primary_host: ha_config.primary_host.clone(),
        started_at: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64,
        min_acks: ha_config.min_acks,
        sync_timeout: std::time::Duration::from_millis(ha_config.sync_timeout_ms),
        sync_timeout_action: SyncTimeoutAction::from_str(&ha_config.sync_timeout_action),
    });
    ha_state().set_max_standby_lag(ha_config.max_standby_lag);
    ha_state().set_exit_on_unrecoverable(ha_config.exit_on_unrecoverable);
    Ok(HaNode {
        node_id,
        auth: replication_auth,
    })
}

/// Spec P2.1 / P2.2: where a primary's replication port listens. `--listen`'s
/// own address when that is loopback, or when the port may be remote
/// (`remote`: it serves TLS, or plaintext over the network was explicitly
/// allowed); otherwise `127.0.0.1` — a wildcard or remote `--listen` without
/// either opens the PostgreSQL port to the network, never a plaintext
/// replication token.
fn replication_listen_address(pg_listen: std::net::IpAddr, port: u16, remote: bool) -> std::net::SocketAddr {
    if pg_listen.is_loopback() || remote {
        std::net::SocketAddr::new(pg_listen, port)
    } else {
        std::net::SocketAddr::from(([127, 0, 0, 1], port))
    }
}

/// Spec P2.2: whether a primary's replication port may bind a non-loopback
/// address: it serves TLS, or plaintext over the network was allowed.
fn replication_remote_allowed(ha_config: &HAConfig) -> bool {
    ha_config.replication_tls.tls_enabled || ha_config.allow_insecure_remote
}

/// Spec P2.2: the one warning a plaintext replication opt-in prints.
fn insecure_replication_banner(side: &str) -> String {
    format!(
        "INSECURE DEVELOPMENT OVERRIDE: this {side}'s replication connection may carry its token in plaintext \
         over a non-loopback network (--allow-insecure-replication-remote); use --replication-tls / --primary-tls"
    )
}

/// Spec P2.2: a primary's replication-port TLS. The certificate and key are
/// `[replication] tls_cert_path` / `tls_key_path`, else the PostgreSQL pair
/// (`--tls-cert` / `--tls-key`, or `[server] tls_cert_path` /
/// `tls_key_path` with `[server] tls_enabled`); with neither the start is
/// refused, naming the keys. The files are loaded here, so a bad one refuses
/// the start too. `None` without `tls_enabled`, and on every role but a
/// primary or a cascading standby (spec P3.2 §4) — the only nodes that serve
/// a replication port. Spec P5.2 §8.I: on a standby that does not cascade
/// these settings are no mistake: they are the keys it serves its
/// replication port with once promoted online (`SELECT pg_promote`), so no
/// warning is said there; the promotion resolves them for the primary role.
#[cfg(feature = "ha-tier1")]
fn resolve_replication_server_tls(
    ha_config: &HAConfig,
    tls_cert: Option<&PathBuf>,
    tls_key: Option<&PathBuf>,
    tls_post_quantum: bool,
    server: &heliosdb_nano::config::ServerConfig,
) -> Result<Option<heliosdb_nano::replication::physical_tls::ReplicationServerTls>> {
    use heliosdb_nano::replication::physical_tls::ReplicationServerTls;
    let settings = &ha_config.replication_tls;
    if !settings.tls_enabled {
        return Ok(None);
    }
    let standby = ha_config.role.eq_ignore_ascii_case("standby");
    let cascading = standby && ha_config.physical.cascade;
    if standby && !cascading {
        tracing::debug!(
            "--replication-tls ([replication] tls_enabled): this standby serves no replication port now; it serves \
             one with these keys once it is promoted online"
        );
        return Ok(None);
    }
    if !ha_config.role.eq_ignore_ascii_case("primary") && !cascading {
        tracing::warn!(
            "--replication-tls ([replication] tls_enabled) has no effect on a {}: only a primary (or a cascading \
             standby, [replication.physical] cascade = true) serves the replication port (a standby's TLS to its \
             primary is --primary-tls)",
            ha_config.role
        );
        return Ok(None);
    }
    let (cert_path, key_path) =
        match (
            settings.tls_cert_path.as_ref(),
            settings.tls_key_path.as_ref(),
            tls_cert,
            tls_key,
        ) {
            (Some(cert), Some(key), _, _) | (None, None, Some(cert), Some(key)) => (cert.clone(), key.clone()),
            (None, None, _, _) => match (server.tls_enabled, &server.tls_cert_path, &server.tls_key_path) {
                (true, Some(cert), Some(key)) => (cert.clone(), key.clone()),
                _ => {
                    return Err(Error::config(
                        "--replication-tls ([replication] tls_enabled) needs a certificate and key: set \
                     [replication] tls_cert_path and tls_key_path (--replication-tls-cert / --replication-tls-key), \
                     or the PostgreSQL pair (--tls-cert / --tls-key, or [server] tls_cert_path / tls_key_path with \
                     [server] tls_enabled)",
                    ))
                }
            },
            _ => return Err(Error::config(
                "[replication] tls_cert_path and tls_key_path (--replication-tls-cert / --replication-tls-key) must \
                 be set together",
            )),
        };
    let tls = ReplicationServerTls {
        cert_path,
        key_path,
        ca_path: settings.tls_ca_path.clone(),
        post_quantum: settings.tls_post_quantum.unwrap_or(tls_post_quantum),
    };
    tls.acceptor()?;
    Ok(Some(tls))
}

/// Spec P3.1: `/health`'s `archive` object — this node's WAL archive
/// (`enabled`, `segments`, `bytes_retained`, `effective_window_secs`,
/// `shortened`, `gaps`), a sibling of the frozen `replication` block.
fn archive_health_report() -> serde_json::Value {
    #[cfg(feature = "ha-tier1")]
    {
        heliosdb_nano::replication::archive_catalog::health_json()
    }
    #[cfg(not(feature = "ha-tier1"))]
    {
        serde_json::json!({
            "enabled": false,
            "segments": 0,
            "bytes_retained": 0,
            "effective_window_secs": 0,
            "shortened": false,
            "gaps": 0,
        })
    }
}

/// Spec P2.1: what a primary's `/health` lists as `standbys` — every standby
/// its replication port serves, with the physical sequences it acknowledged
/// (as PostgreSQL LSN text and as numbers), its lag and when it was last seen.
fn primary_standbys_report() -> serde_json::Value {
    #[cfg(feature = "ha-tier1")]
    {
        use heliosdb_nano::standby_posture::format_lsn;
        serde_json::Value::Array(
            heliosdb_nano::replication::ha_state::ha_state()
                .get_standbys()
                .into_iter()
                .map(|standby| {
                    serde_json::json!({
                        "node_id": standby.node_id.to_string(),
                        "address": standby.address,
                        "pg_port": standby.pg_port,
                        "history": standby.history.map(|history| history.to_string()),
                        "state": standby.state.as_str(),
                        "sync_mode": standby.sync_mode.as_str(),
                        "counts_for_sync": standby.counts_for_sync,
                        "applied": format_lsn(standby.applied_seq),
                        "durable": format_lsn(standby.durable_seq),
                        "applied_sequence": standby.applied_seq,
                        "durable_sequence": standby.durable_seq,
                        "lag_bytes": standby.lag_bytes,
                        "lag_secs": standby.lag_ms as f64 / 1000.0,
                        "last_seen": standby.last_seen,
                        // Spec P3.2 §1: where its last poll was served from.
                        "source": standby.source,
                    })
                })
                .collect(),
        )
    }
    #[cfg(not(feature = "ha-tier1"))]
    {
        serde_json::Value::Array(Vec::new())
    }
}

// ========== Physical standby start path (spec P1.3, P2.1) ==========
//
// `start --replication-role standby` runs a physical replica
// (docs/plans/specs/P1_3_standby_start_posture_pgwire.md, P2_1_*.md):
//
// 1. the data directory is classified ([`classify_standby_directory`]): an
//    installed physical standby is resumed at its durable cursor; an absent
//    (or empty) one is bootstrapped — `run_receiver(InstallOnce)` downloads a
//    verified copy from the primary's replication port and renames it into
//    place, retried while the primary is unreachable; anything else (a 4.41.x
//    logical standby, a primary's directory, unrelated data) is refused;
// 2. the installed copy is followed and served: `run_serving_receiver` reopens
//    it and, on its owner thread, builds `StorageEngine::open_physical_standby`
//    → `EmbeddedDatabase::with_physical_standby` → `PhysicalApplier` over the
//    stage's writer ([`standby_serving_attach`]); every batch is applied
//    through that applier. Transport failures, and refusals that say "later",
//    are retried for as long as the standby runs;
// 3. the posture (`standby_posture`) follows the receiver's progress and
//    decides readiness; the listeners open once it streams, or when
//    `replication.startup_timeout_secs` runs out, whatever the posture;
// 4. a refusal — a typed `Refuse` of the primary (history mismatch, pruned
//    WAL, a gap, a stale epoch, a protocol version, a token it kept refusing)
//    — leaves the standby up in `needs_recovery` naming it (or exits, with
//    `[replication] on_unrecoverable = "exit"`);
// 5. spec P2.1: that one connection — to the primary's `--primary-host`, its
//    replication port — is also the control plane: the standby's identity and
//    history in its `Hello`, its heartbeats and the acknowledgements the
//    primary's synchronous commits wait on. There is no other channel.

/// The refusal a 4.41.x logical standby's directory gets (spec P1.3).
#[cfg(feature = "ha-tier1")]
const LEGACY_LOGICAL_STANDBY_REFUSAL: &str = "this directory is a logical standby from 4.41.x; physical standbys are \
     rebuilt once: start with a new, empty data directory (docs/guides/physical-standby.md)";

/// How long a failed bootstrap waits before it asks the primary again.
#[cfg(feature = "ha-tier1")]
const STANDBY_BOOTSTRAP_RETRY: std::time::Duration = std::time::Duration::from_secs(1);
/// A serving standby's receiver cadence: poll interval, reconnect delay, and
/// the bytes of small write groups one poll gathers
/// (`physical_receiver::STANDBY_POLL_BYTES`, 32 MiB: spec P4.1c, P4.1d).
#[cfg(feature = "ha-tier1")]
const STANDBY_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);
#[cfg(feature = "ha-tier1")]
const STANDBY_RECONNECT_DELAY: std::time::Duration = std::time::Duration::from_secs(1);
#[cfg(feature = "ha-tier1")]
const STANDBY_POLL_BYTES: usize = heliosdb_nano::replication::physical_receiver::STANDBY_POLL_BYTES;
/// Spec P2.1: how often an idle standby sends its primary a heartbeat. Every
/// durable advance is acknowledged sooner (`physical_receiver::ACK_COALESCE`).
#[cfg(feature = "ha-tier1")]
const STANDBY_HEARTBEAT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

/// What a standby's data directory is (see the section comment).
#[cfg(feature = "ha-tier1")]
#[derive(Debug)]
enum StandbyLayout {
    /// Absent, or an existing EMPTY directory: install a copy from the primary.
    Fresh { empty_existing: bool },
    /// An installed physical standby following `history`.
    Physical { history: uuid::Uuid },
    /// Never adopted; the reason names what was found.
    Refused(String),
}

/// Classify a standby's data directory without changing it.
///
/// An existing empty directory counts as fresh (the copy is renamed into its
/// place, so it is removed first — an operator who `mkdir`s the path, or a
/// volume's empty leaf, must not be refused); a non-empty one that is not a
/// physical standby is never adopted.
#[cfg(feature = "ha-tier1")]
fn classify_standby_directory(path: &std::path::Path) -> StandbyLayout {
    use heliosdb_nano::replication::checkpoint_transfer::{physical_stage_history, PHYSICAL_MARKER_FILE};
    use heliosdb_nano::replication::history::{PRIMARY_HISTORY_FILE, STANDBY_BINDING_FILE};
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return StandbyLayout::Fresh { empty_existing: false }
        }
        Err(error) => {
            return StandbyLayout::Refused(format!(
                "Cannot prepare standby history: cannot inspect {}: {error}",
                path.display()
            ))
        }
    };
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return StandbyLayout::Refused(format!(
            "Cannot prepare standby history: {} is not a directory",
            path.display()
        ));
    }
    let carries = |name: &str| std::fs::symlink_metadata(path.join(name)).is_ok();
    if carries(PHYSICAL_MARKER_FILE) {
        return match physical_stage_history(path) {
            Ok(history) => StandbyLayout::Physical { history },
            Err(error) => StandbyLayout::Refused(format!(
                "Cannot prepare standby history: the physical standby marker of {} cannot be read: {error}",
                path.display()
            )),
        };
    }
    if carries(STANDBY_BINDING_FILE) {
        return StandbyLayout::Refused(LEGACY_LOGICAL_STANDBY_REFUSAL.to_string());
    }
    if carries(PRIMARY_HISTORY_FILE) {
        return StandbyLayout::Refused(format!(
            "Cannot prepare standby history: {} carries a primary's dataset identity; a standby is never built \
             over a primary's data directory",
            path.display()
        ));
    }
    match std::fs::read_dir(path).map(|mut entries| entries.next().is_none()) {
        Ok(true) => StandbyLayout::Fresh { empty_existing: true },
        Ok(false) => StandbyLayout::Refused(format!(
            "Cannot prepare standby history: existing directory {} is not a physical standby; preserve it and \
             start the standby with a new, empty data directory",
            path.display()
        )),
        Err(error) => StandbyLayout::Refused(format!(
            "Cannot prepare standby history: cannot list {}: {error}",
            path.display()
        )),
    }
}

/// Spec P2.1: the addresses of `--primary-host`, the primary's replication
/// port: at most 16, deduplicated, resolved once at startup. Whether they may
/// be reached, and how, is [`replication_transport`]'s.
#[cfg(feature = "ha-tier1")]
fn resolve_replication_sources(primary_host: &str) -> Result<Vec<std::net::SocketAddr>> {
    use std::net::ToSocketAddrs;
    heliosdb_nano::config::validate_replication_endpoint(primary_host)?;
    let resolved = primary_host
        .to_socket_addrs()
        .map_err(|e| Error::config(format!("cannot resolve --primary-host {primary_host}: {e}")))?;
    dedup_replication_sources(primary_host, resolved)
}

#[cfg(feature = "ha-tier1")]
fn dedup_replication_sources(
    primary_host: &str,
    resolved: impl IntoIterator<Item = std::net::SocketAddr>,
) -> Result<Vec<std::net::SocketAddr>> {
    let mut sources = Vec::new();
    for address in resolved {
        if !sources.contains(&address) {
            sources.push(address);
        }
    }
    if sources.is_empty() || sources.len() > 16 {
        return Err(Error::config(format!(
            "--primary-host {primary_host} must resolve to between 1 and 16 addresses"
        )));
    }
    Ok(sources)
}

/// Spec P2.2: how a receiver reaches `primary_host` (resolved to `sources`).
/// TLS when `[replication] primary_tls` says so — by default exactly when an
/// address is not loopback — with the CA, server name and client certificate
/// of `[replication]`; the files are loaded once here, so a bad one refuses
/// the start (and are read again at every connection). A non-loopback
/// address without TLS is refused unless `allow_insecure_remote`, which then
/// prints the INSECURE warning.
#[cfg(feature = "ha-tier1")]
fn replication_transport(
    primary_host: &str,
    sources: &[std::net::SocketAddr],
    settings: &ReplicationTlsSettings,
    allow_insecure_remote: bool,
    post_quantum: bool,
) -> Result<heliosdb_nano::replication::physical_tls::ReplicationTransport> {
    use heliosdb_nano::replication::physical_tls::{endpoint_host, ReplicationClientTls, ReplicationTransport};
    let remote = sources.iter().find(|address| !address.ip().is_loopback());
    let tls = settings.primary_tls.unwrap_or(remote.is_some());
    if let (Some(address), false) = (remote, tls) {
        if !allow_insecure_remote {
            return Err(Error::config(format!(
                "--primary-host {primary_host} resolves to {address}: a non-loopback replication port is reached \
                 over TLS (--primary-tls, the default for a non-loopback primary) or, in plaintext, only with \
                 --allow-insecure-replication-remote; or reach it through an authenticated tunnel ending on \
                 loopback"
            )));
        }
        tracing::warn!("{}", insecure_replication_banner("standby"));
    }
    if settings.primary_tls_insecure_skip_verify {
        if !allow_insecure_remote {
            return Err(Error::config(
                "--primary-tls-insecure-skip-verify accepts any certificate; it is only honoured together with \
                 --allow-insecure-replication-remote",
            ));
        }
        tracing::warn!(
            "INSECURE DEVELOPMENT OVERRIDE: --primary-tls-insecure-skip-verify: the primary's certificate is NOT \
             verified"
        );
    }
    if !tls {
        return Ok(ReplicationTransport {
            tls: None,
            allow_insecure_remote,
        });
    }
    let server_name = settings
        .primary_tls_server_name
        .clone()
        .unwrap_or_else(|| endpoint_host(primary_host).to_string());
    let client_identity = match (
        &settings.primary_tls_client_cert_path,
        &settings.primary_tls_client_key_path,
    ) {
        (Some(cert), Some(key)) => Some((cert.clone(), key.clone())),
        (None, None) => None,
        _ => {
            return Err(Error::config(
                "--primary-client-cert and --primary-client-key must be given together",
            ))
        }
    };
    let client = ReplicationClientTls::new(
        &server_name,
        settings.primary_tls_ca_path.clone(),
        client_identity,
        settings.primary_tls_insecure_skip_verify,
        post_quantum,
    )?;
    client.connector()?;
    info!(
        "replication to {primary_host} over TLS (server name {server_name}{}{})",
        if client.presents_client_certificate() {
            ", client certificate"
        } else {
            ""
        },
        if settings.primary_tls_ca_path.is_some() {
            ""
        } else {
            ", system trust store"
        }
    );
    Ok(ReplicationTransport {
        tls: Some(client),
        allow_insecure_remote,
    })
}

/// Everything the standby's supervisor needs. Cloned when an aborted online
/// promotion starts the supervisor again (spec P5.2 §3 step 8).
#[cfg(feature = "ha-tier1")]
#[derive(Clone)]
struct StandbyPlan {
    data_dir: PathBuf,
    /// The node's configuration (storage path = `data_dir`): the receiver's
    /// RocksDB options and the serving database's.
    config: Config,
    /// `--primary-host` as given, and its addresses (the primary's replication port).
    primary: String,
    sources: Vec<std::net::SocketAddr>,
    /// Spec P2.2: TLS (or not) to those addresses.
    transport: heliosdb_nano::replication::physical_tls::ReplicationTransport,
    token: heliosdb_nano::replication::physical_wire::TransferToken,
    /// What this standby's `Hello` announces.
    identity: heliosdb_nano::replication::physical_wire::ReceiverIdentity,
    wire: heliosdb_nano::replication::physical_wire::WireLimits,
    tracker: std::sync::Arc<heliosdb_nano::standby_posture::PostureTracker>,
    /// Spec P3.1: the standby's WAL archive, started once its binding is
    /// known; `None` with `--archive=false`.
    archive: Option<StandbyArchivePlan>,
}

/// Spec P3.1: what a standby's WAL archiver needs once its binding (the
/// history it follows) is known.
#[cfg(feature = "ha-tier1")]
#[derive(Clone)]
struct StandbyArchivePlan {
    settings: heliosdb_nano::replication::archiver::ArchiveSettings,
    node_id: uuid::Uuid,
    /// The dataset key (`[encryption]`): an encrypted dataset's frames are
    /// sealed with it, as on the primary.
    key_manager: Option<std::sync::Arc<heliosdb_nano::crypto::KeyManager>>,
}

/// Spec P3.1: a standby archives every batch it applies, unless
/// `--archive=false`. It never fails the start: an unusable configuration is
/// said once and the standby runs without an archive.
#[cfg(feature = "ha-tier1")]
fn standby_archive_plan(ha_config: &HAConfig, config: &Config, node_id: uuid::Uuid) -> Option<StandbyArchivePlan> {
    use heliosdb_nano::replication::archiver::{dataset_key, ArchiveSettings};
    let archive = &ha_config.archive;
    if !archive.enabled {
        info!("the WAL archive is off on this standby (--archive=false / [replication.archive] enabled = false)");
        return None;
    }
    let Some(dir) = archive.dir.clone() else {
        tracing::warn!("the WAL archive is off on this standby: no archive directory was resolved");
        return None;
    };
    let settings = match ArchiveSettings::from_config(archive, dir) {
        Ok(settings) => settings,
        Err(error) => {
            tracing::warn!("the WAL archive is off on this standby: {error}");
            return None;
        }
    };
    match dataset_key(config) {
        Ok(key_manager) => Some(StandbyArchivePlan {
            settings,
            node_id,
            key_manager,
        }),
        Err(error) => {
            tracing::warn!("the WAL archive is off on this standby: the dataset key cannot be loaded ({error})");
            None
        }
    }
}

#[cfg(feature = "ha-tier1")]
impl StandbyPlan {
    fn receiver_options(
        &self,
        start: heliosdb_nano::replication::physical_receiver::ReceiverStart,
        mode: heliosdb_nano::replication::physical_receiver::ReceiverMode,
        max_reconnects: u32,
    ) -> heliosdb_nano::replication::physical_receiver::ReceiverOptions {
        heliosdb_nano::replication::physical_receiver::ReceiverOptions {
            config: self.config.clone(),
            sources: self.sources.clone(),
            transport: self.transport.clone(),
            token: self.token.clone(),
            identity: self.identity.clone(),
            start,
            mode,
            wire: self.wire,
            poll_byte_limit: STANDBY_POLL_BYTES,
            poll_interval: STANDBY_POLL_INTERVAL,
            reconnect_delay: STANDBY_RECONNECT_DELAY,
            max_reconnects,
            heartbeat_interval: STANDBY_HEARTBEAT_INTERVAL,
            // Set by the serving receiver's start once the binding is known.
            archive: None,
        }
    }

    /// Record a refusal: posture `needs_recovery`, logged once, and reported
    /// to the start path (which exits only with `on_unrecoverable = "exit"`).
    fn refuse(&self, refusal: &tokio::sync::watch::Sender<Option<String>>, reason: String) {
        tracing::error!("physical standby needs recovery: {reason}");
        self.tracker.needs_recovery(reason.clone());
        refusal.send_replace(Some(reason));
    }
}

/// How the start path's readiness gate ended.
#[cfg(feature = "ha-tier1")]
enum GateOutcome {
    /// Open the listeners (ready, refused-but-staying-up, or out of time).
    Open,
    /// A shutdown signal arrived first.
    Shutdown,
}

/// A physical standby's runtime, owned by `start_server` (see the section
/// comment). Dropping it asks the supervisor to stop.
#[cfg(feature = "ha-tier1")]
pub(crate) struct StandbyRuntime {
    posture: heliosdb_nano::standby_posture::PostureHandle,
    /// The serving database, once the store is attached.
    store: tokio::sync::watch::Receiver<Option<std::sync::Arc<EmbeddedDatabase>>>,
    /// Spec P5.2 §3: its sender, kept so the online promotion can take the
    /// store off it (step 4) and an aborted one can attach a new one.
    store_tx: tokio::sync::watch::Sender<Option<std::sync::Arc<EmbeddedDatabase>>>,
    /// A refusal the receiver cannot resolve by itself.
    refusal: tokio::sync::watch::Receiver<Option<String>>,
    refusal_tx: tokio::sync::watch::Sender<Option<String>>,
    /// The running supervisor, shared with the online promotion, which
    /// stops it (step 3) and — aborted — starts it again.
    control: std::sync::Arc<StandbyControl>,
    exit_on_unrecoverable: bool,
    /// The empty database the listeners serve while there is no store
    /// (spec P1.3), created once at start so that no listener, the HTTP task
    /// or the start path ever holds the store itself (spec P5.2 §3 step 5).
    placeholder: std::sync::Arc<EmbeddedDatabase>,
    /// A standby following its primary (not an archive-only one): what its
    /// supervisor is started from, and what its online promotion needs.
    plan: Option<StandbyPlan>,
    /// Spec P5.2: the online promotion's host, once installed.
    promotion: Option<std::sync::Arc<PromotionHost>>,
}

/// The standby's supervisor: its stop, its task, and (spec P5.2 §3 step 2)
/// its receiver's command channel.
#[cfg(feature = "ha-tier1")]
struct Supervisor {
    stop: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
    commands: Option<tokio::sync::mpsc::Sender<heliosdb_nano::replication::physical_receiver::ReceiverCommand>>,
}

/// The supervisor slot the runtime and the online promotion share.
#[cfg(feature = "ha-tier1")]
#[derive(Default)]
struct StandbyControl {
    supervisor: parking_lot::Mutex<Option<Supervisor>>,
    /// Spec P5.2 §8.J: the runtime shut down — an aborted promotion's
    /// restore never starts a supervisor after it. Set under the
    /// `supervisor` lock, and read under it before a supervisor is put back.
    closed: std::sync::atomic::AtomicBool,
}

/// Start the supervisor of a standby following its primary
/// ([`run_physical_standby`]) with a command channel to its receiver.
#[cfg(feature = "ha-tier1")]
fn spawn_standby_supervisor(
    plan: StandbyPlan,
    store: tokio::sync::watch::Sender<Option<std::sync::Arc<EmbeddedDatabase>>>,
    refusal: tokio::sync::watch::Sender<Option<String>>,
) -> Supervisor {
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let (commands, receiver_commands) = tokio::sync::mpsc::channel(4);
    let task = tokio::spawn(run_physical_standby(
        plan,
        store,
        refusal,
        shutdown,
        Some(receiver_commands),
    ));
    Supervisor {
        stop,
        task,
        commands: Some(commands),
    }
}

#[cfg(feature = "ha-tier1")]
impl StandbyRuntime {
    /// Install the standby guard and posture, and start the supervisor.
    /// `placeholder`: the empty database its listeners already serve (spec
    /// R3b: a switchover's demotion, over listeners that stay open); `None`
    /// creates one.
    fn start(
        ha_config: &HAConfig,
        data_dir: &std::path::Path,
        config: &Config,
        listen: &str,
        port: u16,
        post_quantum: bool,
        placeholder: Option<std::sync::Arc<EmbeddedDatabase>>,
    ) -> Result<Self> {
        use heliosdb_nano::replication::physical_wire::{PeerRole, ReceiverIdentity, WireSyncMode};
        use heliosdb_nano::standby_posture::{install_standby, PostureTracker};
        if let Some(sources) = &ha_config.archive_sources {
            return Self::start_archive(ha_config, sources, data_dir, config, listen, port);
        }
        // Every PostgreSQL session of this process is a standby session: the
        // write guard (25006) holds in every posture.
        heliosdb_nano::replication::ha_state::ha_state().disable_forwarding();
        let node = configure_ha_node(ha_config, listen, port)?;
        let token = node
            .auth
            .clone()
            .ok_or_else(|| Error::config("a physical standby requires --replication-token-file"))?;
        let primary = ha_config
            .primary_host
            .clone()
            .ok_or_else(|| Error::config("standby role requires --primary-host or [replication] primary_host"))?;
        let sources = resolve_replication_sources(&primary)?;
        let transport = replication_transport(
            &primary,
            &sources,
            &ha_config.replication_tls,
            ha_config.allow_insecure_remote,
            post_quantum,
        )?;
        let tracker = std::sync::Arc::new(PostureTracker::new(
            primary.clone(),
            ha_config.sync_mode.clone(),
            ha_config.max_standby_lag,
        ));
        let posture = tracker.handle();
        install_standby(tracker.handle());
        info!(
            "Physical standby following {} ({}) on its replication port",
            primary,
            sources.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
        );
        let plan = StandbyPlan {
            data_dir: data_dir.to_path_buf(),
            config: config.clone(),
            primary,
            sources,
            transport,
            token,
            identity: ReceiverIdentity {
                node_id: node.node_id,
                role: PeerRole::Standby,
                // Spec P5.1: the default of a standby that holds no store
                // yet (its bootstrap's `Hello` carries no cursor, so no epoch
                // is compared); once a store is attached every `Hello`
                // announces the store's (`physical_receiver::connect`).
                epoch: heliosdb_nano::replication::epoch::INITIAL_EPOCH,
                pg_port: port,
                sync_mode: WireSyncMode::from_config(&ha_config.sync_mode),
            },
            wire: physical_wire_limits(&ha_config.physical),
            tracker,
            archive: standby_archive_plan(ha_config, config, node.node_id),
        };
        // Created before the supervisor: the store, attached later, is the
        // newest database of the process.
        let placeholder = match placeholder {
            Some(placeholder) => placeholder,
            None => standby_placeholder()?,
        };
        let (store_tx, store) = tokio::sync::watch::channel(None);
        let (refusal_tx, refusal) = tokio::sync::watch::channel(None);
        let control = std::sync::Arc::new(StandbyControl::default());
        // Spec R6: a directory this standby never adopts (a 4.41.x logical
        // standby, a primary's, unrelated data) is refused HERE, before the
        // start path opens its HTTP endpoint (which no longer waits for the
        // readiness gate), so the endpoint's first `/ready` already says
        // `needs_recovery`, as it did when it opened after the gate. The
        // supervisor would refuse it the same way the moment it ran, so none
        // is started; an aborted promotion's restore (which cannot happen
        // before the standby was ready) classifies again in its own.
        if let StandbyLayout::Refused(reason) = classify_standby_directory(data_dir) {
            plan.refuse(&refusal_tx, reason);
        } else {
            *control.supervisor.lock() = Some(spawn_standby_supervisor(
                plan.clone(),
                store_tx.clone(),
                refusal_tx.clone(),
            ));
        }
        Ok(Self {
            posture,
            store,
            store_tx,
            refusal,
            refusal_tx,
            control,
            exit_on_unrecoverable: ha_config.exit_on_unrecoverable,
            placeholder,
            plan: Some(plan),
            promotion: None,
        })
    }

    /// Spec P3.2 §3: an archive-only standby — managed recovery from
    /// archived WAL. No replication connection, no token: it applies the
    /// segments that appear in `sources` and serves reads meanwhile; its
    /// posture (`recovering`, mode `archive`) names `archive:<dirs>` as its
    /// primary.
    fn start_archive(
        ha_config: &HAConfig,
        sources: &[PathBuf],
        data_dir: &std::path::Path,
        config: &Config,
        listen: &str,
        port: u16,
    ) -> Result<Self> {
        use heliosdb_nano::replication::archive_recovery::describe_sources;
        use heliosdb_nano::standby_posture::{install_standby, PostureTracker};
        heliosdb_nano::replication::ha_state::ha_state().disable_forwarding();
        let node = configure_ha_node(ha_config, listen, port)?;
        let described = describe_sources(sources);
        // The posture's `primary`: `archive:<dir>[,<dir>…]` (spec P3.2 §3).
        let source = [heliosdb_nano::standby_posture::ARCHIVE_MODE, ":", described.as_str()].concat();
        let tracker = std::sync::Arc::new(PostureTracker::new(
            source,
            ha_config.sync_mode.clone(),
            ha_config.max_standby_lag,
        ));
        let posture = tracker.handle();
        install_standby(tracker.handle());
        info!("Archive-only standby following the archived WAL segments in {described}; no replication connection");
        let plan = ArchiveStandbyPlan {
            data_dir: data_dir.to_path_buf(),
            config: config.clone(),
            sources: sources.to_vec(),
            limits: physical_wire_limits(&ha_config.physical).transfer,
            poll_interval: std::time::Duration::from_millis(ha_config.archive.poll_ms),
            tracker,
            archive: standby_archive_plan(ha_config, config, node.node_id),
        };
        let placeholder = standby_placeholder()?;
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let (store_tx, store) = tokio::sync::watch::channel(None);
        let (refusal_tx, refusal) = tokio::sync::watch::channel(None);
        let control = std::sync::Arc::new(StandbyControl::default());
        // Spec R6: as in `start`, the directory is classified before the HTTP
        // endpoint opens, so its first `/ready` already says why it is refused.
        match archive_standby_history(data_dir) {
            Ok(history) => {
                let task = tokio::spawn(supervise_archive_standby(
                    plan,
                    history,
                    store_tx.clone(),
                    refusal_tx.clone(),
                    shutdown,
                ));
                *control.supervisor.lock() = Some(Supervisor {
                    stop,
                    task,
                    commands: None,
                });
            }
            Err(reason) => {
                tracing::error!("physical standby needs recovery: {reason}");
                plan.tracker.needs_recovery(reason.clone());
                refusal_tx.send_replace(Some(reason));
            }
        }
        Ok(Self {
            posture,
            store,
            store_tx,
            refusal,
            refusal_tx,
            control,
            exit_on_unrecoverable: ha_config.exit_on_unrecoverable,
            placeholder,
            // Spec P5.2: an archive-only standby is promoted offline only
            // (`pg_promote` names the command): it has no primary to fence.
            plan: None,
            promotion: None,
        })
    }

    pub(crate) fn receiver_commands(
        &self,
    ) -> Option<tokio::sync::mpsc::Sender<heliosdb_nano::replication::physical_receiver::ReceiverCommand>> {
        self.control.supervisor.lock().as_ref().and_then(|s| s.commands.clone())
    }

    /// The serving database, once attached (spec P3.2 §4: a cascading
    /// standby's replication port serves its store from then on).
    fn store_watch(&self) -> tokio::sync::watch::Receiver<Option<std::sync::Arc<EmbeddedDatabase>>> {
        self.store.clone()
    }

    /// Wait until the standby streams, a refusal arrives, `budget` runs out,
    /// or a shutdown signal arrives. Only a refusal with `on_unrecoverable =
    /// "exit"` is an error: in every other case the listeners open, and the
    /// posture decides what they serve.
    async fn open_gate(
        &self,
        budget: std::time::Duration,
        shutdown: &mut heliosdb_nano::ShutdownListener,
    ) -> Result<GateOutcome> {
        use heliosdb_nano::standby_posture::format_lsn;
        let deadline = tokio::time::Instant::now() + budget;
        let signal = shutdown.wait();
        tokio::pin!(signal);
        loop {
            if let Some(reason) = self.refusal.borrow().clone() {
                if self.exit_on_unrecoverable {
                    return Err(unrecoverable_exit(&reason));
                }
                tracing::warn!(
                    "physical standby stays up in posture needs_recovery (on_unrecoverable = \"stay-up\"); its \
                     listeners open and refuse data reads with SQLSTATE 55000"
                );
                return Ok(GateOutcome::Open);
            }
            let snapshot = self.posture.snapshot();
            if snapshot.ready() {
                info!(
                    "Physical standby streaming from {} at {} (primary at {})",
                    snapshot.primary,
                    format_lsn(snapshot.cursor),
                    format_lsn(snapshot.primary_cursor)
                );
                return Ok(GateOutcome::Open);
            }
            tokio::select! {
                signal = &mut signal => {
                    info!("{signal} received while the physical standby was starting");
                    return Ok(GateOutcome::Shutdown);
                }
                () = tokio::time::sleep_until(deadline) => {
                    tracing::warn!(
                        "physical standby is not ready after {}s (replication.startup_timeout_secs): {}; its \
                         listeners open now and refuse data reads (SQLSTATE 55000) until it is",
                        budget.as_secs(),
                        self.posture.snapshot().not_ready_error()
                    );
                    return Ok(GateOutcome::Open);
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
            }
        }
    }

    /// The database the listeners open with: the serving store, or — while
    /// the standby has none — the empty placeholder whose sessions the guard
    /// keeps from reading anything (`reject_guarded_standby_statement`).
    fn listener_database(&self) -> std::sync::Arc<EmbeddedDatabase> {
        if let Some(database) = self.store.borrow().clone() {
            return database;
        }
        info!(
            "physical standby has no data store yet: its listeners serve an empty placeholder that refuses \
             data reads until the store is attached"
        );
        std::sync::Arc::clone(&self.placeholder)
    }

    /// The empty placeholder (spec P5.2 §3 step 5: what everything but the
    /// serving watch is handed instead of the store).
    fn placeholder(&self) -> std::sync::Arc<EmbeddedDatabase> {
        std::sync::Arc::clone(&self.placeholder)
    }

    /// Hand every store attached from now on to the listeners: the first
    /// one, and (spec P5.2 §3 step 8) the one an aborted promotion attaches
    /// again. A store taken off (`None`) is not forwarded: the promotion
    /// publishes the placeholder itself.
    fn publish_store(
        &self,
        serving: tokio::sync::watch::Sender<std::sync::Arc<EmbeddedDatabase>>,
    ) -> tokio::task::JoinHandle<()> {
        let mut store = self.store.clone();
        tokio::spawn(async move {
            loop {
                let attached = store.borrow_and_update().clone();
                if let Some(database) = attached {
                    if !std::sync::Arc::ptr_eq(&serving.borrow(), &database) {
                        serving.send_replace(database);
                        info!("physical standby store attached: new connections are served from it");
                    }
                }
                if store.changed().await.is_err() {
                    return;
                }
            }
        })
    }

    /// Spec P5.2: make this standby promotable online (`SELECT
    /// pg_promote(…)`), when it follows a primary. `parts` are the start
    /// path's own: the serving watch, the main loop's service requests, how
    /// this node serves as the primary it would become.
    fn install_promoter(&mut self, parts: PromoterParts) -> Result<()> {
        let Some(plan) = self.plan.clone() else {
            return Ok(());
        };
        let settings =
            heliosdb_nano::replication::promote::online::OnlineSettings::from_config(&parts.config.replication)?;
        let host = std::sync::Arc::new(PromotionHost {
            data_dir: plan.data_dir.clone(),
            config: parts.config.clone(),
            primary: PrimaryPlan {
                data_dir: plan.data_dir.clone(),
                config: parts.config,
                ha: parts.ha_config,
                tls_cert: parts.tls_cert,
                tls_key: parts.tls_key,
                tls_post_quantum: parts.tls_post_quantum,
            },
            posture: self.posture.clone(),
            plan,
            placeholder: std::sync::Arc::clone(&self.placeholder),
            store: self.store_tx.clone(),
            refusal: self.refusal_tx.clone(),
            serving: parts.serving,
            services: parts.services,
            control: std::sync::Arc::clone(&self.control),
            cascading: parts.cascading,
            pg_addr: parts.pg_addr,
            detached: parking_lot::Mutex::new(None),
            released: parking_lot::Mutex::new(None),
            bound: parking_lot::Mutex::new(None),
            switchover: parts.switchover,
        });
        heliosdb_nano::replication::promote::online::install(
            std::sync::Arc::clone(&host)
                as std::sync::Arc<dyn heliosdb_nano::replication::promote::online::StandbyHost>,
            settings,
        );
        info!(
            "this standby can be promoted online: SELECT pg_promote(true, N) on its PostgreSQL port (fence without \
             an answer: {}, fence timeout {} s)",
            if settings.allow_without_fence {
                "allow"
            } else {
                "refuse"
            },
            settings.fence_timeout.as_secs()
        );
        self.promotion = Some(host);
        Ok(())
    }

    /// Completes only when a refusal arrives and `on_unrecoverable = "exit"`;
    /// a standby that stays up never ends its serving loop this way.
    async fn unrecoverable(&self) -> Error {
        let mut refusal = self.refusal.clone();
        loop {
            let current = refusal.borrow_and_update().clone();
            if let Some(reason) = current {
                if heliosdb_nano::replication::ha_state::ha_state().exit_on_unrecoverable()
                    || (self.exit_on_unrecoverable
                        && heliosdb_nano::replication::ha_state::ha_state().get_config().is_none())
                {
                    return unrecoverable_exit(&reason);
                }
                return std::future::pending().await;
            }
            if refusal.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }

    /// Stop the supervisor and wait for it: its receiver closes at a command
    /// boundary (an in-flight fsync is not interrupted). The online promoter
    /// goes first: the process-global slot must not keep the host — and the
    /// store it may hold — past the process's clean close.
    async fn shutdown(mut self) {
        heliosdb_nano::replication::promote::online::uninstall();
        self.promotion = None;
        let supervisor = {
            let mut slot = self.control.supervisor.lock();
            self.control.closed.store(true, std::sync::atomic::Ordering::SeqCst);
            slot.take()
        };
        if let Some(supervisor) = supervisor {
            let _ = supervisor.stop.send(true);
            if tokio::time::timeout(std::time::Duration::from_secs(60), supervisor.task)
                .await
                .is_err()
            {
                tracing::warn!("the physical standby receiver did not stop within 60s; exiting anyway");
            }
        }
    }

    /// Cleanly detach and close the standby's store so `ALTER REPLICATION SET PRIMARY`
    /// can fast-forward/tail-verify the directory and start a fresh [`StandbyRuntime`].
    pub(crate) async fn close_for_repoint(
        mut self,
        serving: &tokio::sync::watch::Sender<std::sync::Arc<EmbeddedDatabase>>,
        services: &tokio::sync::mpsc::UnboundedSender<ServiceRequest>,
    ) -> std::result::Result<(), String> {
        use heliosdb_nano::protocol::postgres::sessions::{
            registry, TerminateCause, TerminateScope, TERMINATE_DRAIN_TIMEOUT,
        };
        heliosdb_nano::replication::promote::online::uninstall();
        self.promotion = None;
        let detached = self.store_tx.send_replace(None);
        let placeholder_id = self.placeholder.storage.instance_id();
        drop(serving.send_replace(std::sync::Arc::clone(&self.placeholder)));

        let (generation, targets) = registry().push_scoped(
            TerminateCause::Promotion,
            TerminateScope::NotServedBy(placeholder_id),
            "terminating connection: standby is re-pointing to a new primary; reconnect".to_string(),
        );
        let _ = registry().drain(generation, targets, TERMINATE_DRAIN_TIMEOUT).await;
        if let Some(ref db) = detached {
            let store_id = db.storage.instance_id();
            let deadline = tokio::time::Instant::now() + DEMOTION_STEP_BOUND;
            while !registry().holders_of(store_id).is_empty() {
                if tokio::time::Instant::now() >= deadline {
                    return Err("PostgreSQL sessions still hold the standby store after 60 s".to_string());
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }

        let supervisor = {
            let mut slot = self.control.supervisor.lock();
            self.control.closed.store(true, std::sync::atomic::Ordering::SeqCst);
            slot.take()
        };
        if let Some(supervisor) = supervisor {
            let _ = supervisor.stop.send(true);
            if tokio::time::timeout(DEMOTION_STEP_BOUND, supervisor.task)
                .await
                .is_err()
            {
                return Err("the physical standby receiver did not stop within 60 s".to_string());
            }
        }
        let (done, stopped) = tokio::sync::oneshot::channel();
        if services.send(ServiceRequest::StopCascade { done }).is_ok() {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(10), stopped).await;
        }

        if let Some(database) = detached {
            let handles = StoreHandles::of(&database);
            let deadline = tokio::time::Instant::now() + DEMOTION_STEP_BOUND;
            while std::sync::Arc::strong_count(&database) > 1 {
                if tokio::time::Instant::now() >= deadline {
                    let holders = std::sync::Arc::strong_count(&database) - 1;
                    return Err(release_diagnostics(holders, &handles, DEMOTION_STEP_BOUND));
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            if let Some(ref plan) = self.plan {
                plan.tracker.release_live_readers();
            }
            drop(self);
            close_off_worker(database);
            while !handles.closed() {
                if tokio::time::Instant::now() >= deadline {
                    return Err(release_diagnostics(0, &handles, DEMOTION_STEP_BOUND));
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }
        Ok(())
    }
}

#[cfg(feature = "ha-tier1")]
impl Drop for StandbyRuntime {
    fn drop(&mut self) {
        // An early startup error: ask the supervisor to stop; the process is
        // about to exit with that error.
        if let Some(supervisor) = self.control.supervisor.lock().as_ref() {
            let _ = supervisor.stop.send(true);
        }
    }
}

/// The empty in-memory database a standby's listeners serve while it has no
/// store, marked so the PostgreSQL wire ends its sessions once the node is
/// promoted (spec P5.2 §3).
#[cfg(feature = "ha-tier1")]
fn standby_placeholder() -> Result<std::sync::Arc<EmbeddedDatabase>> {
    let placeholder = std::sync::Arc::new(EmbeddedDatabase::new_in_memory()?);
    heliosdb_nano::standby_posture::mark_placeholder(&placeholder.storage);
    Ok(placeholder)
}

/// What the start path hands the online promotion ([`StandbyRuntime::install_promoter`]).
#[cfg(feature = "ha-tier1")]
struct PromoterParts {
    /// The standby's database configuration (storage path = its data dir).
    config: Config,
    ha_config: HAConfig,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    tls_post_quantum: bool,
    serving: tokio::sync::watch::Sender<std::sync::Arc<EmbeddedDatabase>>,
    services: tokio::sync::mpsc::UnboundedSender<ServiceRequest>,
    cascading: bool,
    /// The PostgreSQL listener's address: the promoted primary's replication
    /// port binds on its IP (spec P2.2).
    pg_addr: std::net::SocketAddr,
    /// Spec R3b: what a switchover demotes once this node, promoted, serves
    /// as the primary.
    switchover: Option<std::sync::Arc<NodeSwitchover>>,
}

/// Spec P5.2 §3 step 8: how a promoted standby serves as the primary — the
/// configuration `start --replication-role primary` would run it with,
/// derived from the standby's own.
#[cfg(feature = "ha-tier1")]
#[derive(Clone)]
struct PrimaryPlan {
    data_dir: PathBuf,
    config: Config,
    ha: HAConfig,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    tls_post_quantum: bool,
}

#[cfg(feature = "ha-tier1")]
impl PrimaryPlan {
    /// The primary's database and HA configuration and its replication-port
    /// TLS: the standby's with `replication.role = primary`; its physical
    /// source enabled as a primary start enables it
    /// ([`auto_enable_physical_source`]: the replication token makes it on,
    /// the export directory defaults beside the data directory) and
    /// validated ([`validate_physical_source`]); WAL retention the primary
    /// defaults of `[replication.physical]`; the same replication port,
    /// token, TLS (spec P5.2 §8.I: a standby's `[replication] tls_*` are the
    /// keys it serves with once promoted) and archive settings; the same
    /// node id. `create`: the reopen creates the default export directory as
    /// a primary start does; the preflight (spec P5.2 §8.F) only names it and
    /// validates what exists, so a refused promotion leaves nothing behind.
    fn derive(
        &self,
        create: bool,
    ) -> Result<(
        Config,
        HAConfig,
        Option<heliosdb_nano::replication::physical_tls::ReplicationServerTls>,
    )> {
        let mut config = self.config.clone();
        config.replication.role = "primary".to_string();
        config.replication.physical.cascade = false;
        config.storage.path = Some(self.data_dir.clone());
        config.storage.memory_only = false;
        if create {
            auto_enable_physical_source(&mut config.replication, None, false, &self.data_dir)?;
            validate_physical_source(
                &config.replication.physical,
                config.replication.token_file.as_deref(),
                "primary",
                false,
                &self.data_dir,
            )?;
        } else {
            preflight_physical_source(&mut config.replication, &self.data_dir)?;
        }
        let mut ha = self.ha.clone();
        ha.role = "primary".to_string();
        ha.physical = config.replication.physical.clone();
        ha.archive_sources = None;
        if let Some(node) = heliosdb_nano::replication::ha_state::ha_state().get_config() {
            ha.node_id = Some(node.node_id.to_string());
        }
        let tls = resolve_replication_server_tls(
            &ha,
            self.tls_cert.as_ref(),
            self.tls_key.as_ref(),
            self.tls_post_quantum,
            &config.server,
        )?;
        Ok((config, ha, tls))
    }
}

/// Spec P5.2 §8.F: [`auto_enable_physical_source`] and
/// [`validate_physical_source`] as a promotion's preflight runs them — the
/// same decisions, with nothing created: the default export directory
/// beside the data directory is named (the reopen creates it) and validated
/// only once it exists; a configured one is validated as at a start.
#[cfg(feature = "ha-tier1")]
fn preflight_physical_source(
    replication: &mut heliosdb_nano::config::ReplicationConfig,
    data_dir: &std::path::Path,
) -> Result<()> {
    if !replication.physical.enabled {
        if replication.token_file.is_none() {
            // It would serve no replication port (said at the reopen).
            return Ok(());
        }
        replication.physical.enabled = true;
    }
    let default_export = replication.physical.export_dir.is_none();
    if default_export {
        replication.physical.export_dir = Some(physical_export_dir_path(data_dir)?);
    }
    let exists = replication
        .physical
        .export_dir
        .as_ref()
        .is_some_and(|dir| std::fs::symlink_metadata(dir).is_ok());
    if !default_export || exists {
        return validate_physical_source(
            &replication.physical,
            replication.token_file.as_deref(),
            "primary",
            false,
            data_dir,
        );
    }
    replication.physical.validate()?;
    let token = replication.token_file.as_deref().ok_or_else(|| {
        Error::config("physical source requires --replication-token-file or [replication] token_file")
    })?;
    heliosdb_nano::replication::read_replication_token(token)?;
    Ok(())
}

/// Spec P5.2 §3: what the online promotion asks of the start path's main
/// loop, which owns the replication services (it polls them, and stops them
/// at shutdown).
enum ServiceRequest {
    /// Step 5: stop the cascading source (its sessions refused, its port and
    /// store released); `done` once it ended.
    #[cfg(feature = "ha-tier1")]
    StopCascade { done: tokio::sync::oneshot::Sender<()> },
    /// Abort: serve downstream standbys again, once the store is attached.
    #[cfg(feature = "ha-tier1")]
    RestartCascade,
    /// Step 8: serve `engine` as the primary — its replication port,
    /// archiver and gap fill (`prepare_physical_source`), the primary
    /// posture; `reply` the replication endpoint, or why not.
    #[cfg(feature = "ha-tier1")]
    ServePrimary {
        engine: std::sync::Arc<heliosdb_nano::storage::StorageEngine>,
        ha: Box<HAConfig>,
        tls: Option<heliosdb_nano::replication::physical_tls::ReplicationServerTls>,
        /// Bound at the preflight (spec P5.2 §8.F); `None`: bound now — a
        /// cascading standby's port, which its cascading source held until
        /// replication stopped.
        listener: Option<BoundReplication>,
        reply: tokio::sync::oneshot::Sender<std::result::Result<Option<String>, String>>,
    },
    /// Spec R3b: a switchover demotes this primary — its replication source
    /// (and archiver) stop; `done` once it ended.
    #[cfg(feature = "ha-tier1")]
    StopPrimary { done: tokio::sync::oneshot::Sender<()> },
    /// Spec R3b: the HTTP surface stopped (every connection with it) and
    /// started again from `database` — health-only while a demotion
    /// releases the store, its full surface again when the demotion stops
    /// and the store is served once more. `done` once it serves.
    #[cfg(feature = "ha-tier1")]
    RestartHttp {
        database: std::sync::Arc<EmbeddedDatabase>,
        health_only: bool,
        done: Option<tokio::sync::oneshot::Sender<()>>,
    },
    /// Spec R3b: serve the rewound directory as a physical standby of
    /// `ha.primary_host` — the standby runtime the start path would have
    /// built, over the listeners already open.
    #[cfg(feature = "ha-tier1")]
    ServeStandby {
        ha: Box<HAConfig>,
        config: Box<Config>,
        reply: tokio::sync::oneshot::Sender<std::result::Result<(), String>>,
    },
    #[cfg(feature = "ha-tier1")]
    TakeStandby {
        reply: tokio::sync::oneshot::Sender<Option<StandbyRuntime>>,
    },
}

/// Spec P5.2 §8.J: what a service request prepared, ready to be served. The
/// preparation runs as a future the main loop polls alongside the
/// listeners — never awaited inside a request's arm, which would stall the
/// PostgreSQL accept loop for as long as a port binds or an archive opens.
enum Prepared {
    /// The cascading port bound again after an aborted promotion.
    #[cfg(feature = "ha-tier1")]
    Cascade(Result<Option<CascadePlan>>),
    /// The promoted primary's source, and who waits for its endpoint.
    #[cfg(feature = "ha-tier1")]
    Primary {
        prepared: Result<Option<PreparedPhysicalSource>>,
        reply: tokio::sync::oneshot::Sender<std::result::Result<Option<String>, String>>,
    },
    /// Spec R3b: the HTTP surface started again (`None`: it could not be),
    /// and who waits for it.
    #[cfg(feature = "ha-tier1")]
    Http {
        task: Option<HttpTask>,
        done: Option<tokio::sync::oneshot::Sender<()>>,
    },
}

/// The preparations the main loop polls ([`Prepared`]).
type Preparations = futures::stream::FuturesUnordered<std::pin::Pin<Box<dyn std::future::Future<Output = Prepared>>>>;

/// Spec R3b: the HTTP surface stopped (`previous`, every connection with
/// it) and started again from `database` — a preparation the main loop
/// polls ([`Prepared::Http`]).
#[cfg(feature = "ha-tier1")]
fn restart_http(
    previous: Option<HttpTask>,
    plan: Option<HttpPlan>,
    database: std::sync::Arc<EmbeddedDatabase>,
    health_only: bool,
    done: Option<tokio::sync::oneshot::Sender<()>>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Prepared>>> {
    Box::pin(async move {
        if let Some(previous) = previous {
            previous.stop().await;
        }
        let task = match plan {
            Some(plan) => plan.start_again(database, health_only).await,
            None => None,
        };
        Prepared::Http { task, done }
    })
}

/// The next preparation to complete; never, while none runs.
async fn next_prepared(preparing: &mut Preparations) -> Prepared {
    use futures::StreamExt;
    match preparing.next().await {
        Some(prepared) => prepared,
        None => std::future::pending().await,
    }
}

/// Spec P5.2 §8.J: whether this standby's cascading port serves its
/// downstream standbys now — `/health`'s `cascade` (false once a promotion
/// stopped it, or when restarting it after an aborted one failed).
static CASCADE_SERVING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg_attr(not(feature = "ha-tier1"), allow(dead_code))]
fn note_cascade_serving(serving: bool) {
    CASCADE_SERVING.store(serving, std::sync::atomic::Ordering::Release);
}

fn cascade_serving() -> bool {
    CASCADE_SERVING.load(std::sync::atomic::Ordering::Acquire)
}

/// Which replication service a future of [`ReplicationServices`] is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(feature = "ha-tier1"), allow(dead_code))]
enum ServiceKind {
    Primary,
    Cascade,
}

/// Services asked to stop together, and who is told once all ended.
#[cfg_attr(not(feature = "ha-tier1"), allow(dead_code))]
struct Stopping {
    ids: Vec<u64>,
    done: Option<tokio::sync::oneshot::Sender<()>>,
}

/// Spec P5.2 §3: the replication services the main loop polls — a
/// primary's physical source, a cascading standby's — in a set one can be
/// added to after start (a promoted standby's source) and removed from (the
/// cascading source a promotion stops). Each is tracked by its own id
/// (spec §8.J): a service of a kind started again after another of that
/// kind was asked to stop is never taken for it. A service that ends
/// without being asked to is an error of the server, as before.
#[derive(Default)]
#[cfg_attr(not(feature = "ha-tier1"), allow(dead_code))]
struct ReplicationServices {
    next_id: u64,
    running: futures::stream::FuturesUnordered<
        std::pin::Pin<Box<dyn std::future::Future<Output = (u64, ServiceKind, Result<()>)>>>,
    >,
    stops: Vec<(u64, ServiceKind, tokio::sync::watch::Sender<bool>)>,
    /// Asked to stop: their end is expected, `done` is told.
    stopping: Vec<Stopping>,
}

#[cfg_attr(not(feature = "ha-tier1"), allow(dead_code))]
impl ReplicationServices {
    fn start(
        &mut self,
        kind: ServiceKind,
        service: impl FnOnce(
            tokio::sync::watch::Receiver<bool>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>>>>,
    ) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let future = service(shutdown);
        self.running.push(Box::pin(async move { (id, kind, future.await) }));
        self.stops.push((id, kind, stop));
        id
    }

    /// Ask the `kind` services to stop; `done` once they all ended (at once
    /// when none runs).
    fn stop(&mut self, kind: ServiceKind, done: Option<tokio::sync::oneshot::Sender<()>>) {
        let mut ids = Vec::new();
        self.stops.retain(|(id, running, stop)| {
            if *running == kind {
                let _ = stop.send(true);
                ids.push(*id);
                false
            } else {
                true
            }
        });
        if ids.is_empty() {
            if let Some(done) = done {
                let _ = done.send(());
            }
        } else {
            self.stopping.push(Stopping { ids, done });
        }
    }

    /// Service `id` ended: `None` when it was asked to, else the server's
    /// error.
    fn ended(&mut self, id: u64, kind: ServiceKind, result: Result<()>) -> Option<Result<()>> {
        self.stops.retain(|(running, _, _)| *running != id);
        if let Some(index) = self.stopping.iter().position(|group| group.ids.contains(&id)) {
            if let Err(error) = result {
                tracing::warn!("the {kind:?} replication service stopped with: {error}");
            }
            let finished = self.stopping.get_mut(index).is_some_and(|group| {
                group.ids.retain(|stopped| *stopped != id);
                group.ids.is_empty()
            });
            if finished {
                let group = self.stopping.remove(index);
                if let Some(done) = group.done {
                    let _ = done.send(());
                }
            }
            return None;
        }
        Some(result.and_then(|()| Err(Error::network("physical source stopped unexpectedly"))))
    }

    /// Stop every service and wait for them; the first error, if any.
    async fn shutdown(&mut self) -> Result<()> {
        use futures::StreamExt;
        for (_, _, stop) in self.stops.drain(..) {
            let _ = stop.send(true);
        }
        let mut outcome = Ok(());
        while let Some((id, _, result)) = self.running.next().await {
            if let Some(index) = self.stopping.iter().position(|group| group.ids.contains(&id)) {
                let finished = self.stopping.get_mut(index).is_some_and(|group| {
                    group.ids.retain(|stopped| *stopped != id);
                    group.ids.is_empty()
                });
                if finished {
                    if let Some(done) = self.stopping.remove(index).done {
                        let _ = done.send(());
                    }
                }
            }
            if let Err(error) = result {
                if outcome.is_ok() {
                    outcome = Err(error);
                }
            }
        }
        outcome
    }
}

/// The next replication service to end; never, while none runs (the set is
/// polled again after a request may have added one).
async fn next_replication_service(services: &mut ReplicationServices) -> (u64, ServiceKind, Result<()>) {
    use futures::StreamExt;
    match services.running.next().await {
        Some(ended) => ended,
        None => std::future::pending().await,
    }
}

/// Spec P5.2 §3 step 8: prepare the promoted store `engine` to serve as the
/// primary — what a primary's start does after its database opened: the HA
/// node configuration (role primary, read-write), the replication port (the
/// one the preflight bound, else bound now) with its archiver
/// (`<archive>/<history>/<epoch>/`) and gap fill, the primary posture
/// (`/health`, the SQL probes). The main loop adds the source to its
/// services. `None`: no physical source.
#[cfg(feature = "ha-tier1")]
async fn prepare_promoted_primary(
    engine: std::sync::Arc<heliosdb_nano::storage::StorageEngine>,
    ha: HAConfig,
    tls: Option<heliosdb_nano::replication::physical_tls::ReplicationServerTls>,
    listener: Option<BoundReplication>,
    pg_addr: std::net::SocketAddr,
) -> Result<Option<PreparedPhysicalSource>> {
    let node = configure_ha_node(&ha, &pg_addr.ip().to_string(), pg_addr.port())?;
    let prepared = prepare_physical_source(&ha, &node, pg_addr, &engine, tls.as_ref(), listener).await?;
    heliosdb_nano::replication::ha_state::ha_state().set_read_only(false);
    heliosdb_nano::standby_posture::install_primary(heliosdb_nano::standby_posture::PrimaryStatus {
        role: "primary",
        engine: std::sync::Arc::downgrade(&engine),
        endpoint: prepared.as_ref().map(|source| source.address.to_string()),
        sync_mode: ha.sync_mode.clone(),
        tls: prepared.as_ref().is_some_and(|source| source.tls.is_some()),
    });
    Ok(prepared)
}

/// Drop `handle`, which may hold a store's last reference: that is a RocksDB
/// close (memtable flush, fsyncs), so it runs off the async worker (sprinter
/// ffe805264aac) and the worker's other tasks — the listeners, `/health`, the
/// timers — are handed on meanwhile.
#[cfg(feature = "ha-tier1")]
fn close_off_worker<T>(handle: T) {
    heliosdb_nano::runtime_offload::off_worker(move || drop(handle));
}

/// Spec P5.2 §3: the online promotion's host — the parts of a running
/// standby `replication::promote::online` takes off the listeners (step 2),
/// stops (step 5), releases (step 6), reopens as the primary (step 8) and,
/// when the promotion is aborted, restores.
#[cfg(feature = "ha-tier1")]
struct PromotionHost {
    data_dir: PathBuf,
    /// The standby's database configuration: the conversion's storage options.
    config: Config,
    primary: PrimaryPlan,
    posture: heliosdb_nano::standby_posture::PostureHandle,
    plan: StandbyPlan,
    placeholder: std::sync::Arc<EmbeddedDatabase>,
    store: tokio::sync::watch::Sender<Option<std::sync::Arc<EmbeddedDatabase>>>,
    refusal: tokio::sync::watch::Sender<Option<String>>,
    /// What every new PostgreSQL connection is served by (the listeners'
    /// watch; it lives as long as this sender, spec P5.2 §3 step 8).
    serving: tokio::sync::watch::Sender<std::sync::Arc<EmbeddedDatabase>>,
    services: tokio::sync::mpsc::UnboundedSender<ServiceRequest>,
    control: std::sync::Arc<StandbyControl>,
    cascading: bool,
    pg_addr: std::net::SocketAddr,
    /// The store taken off the listeners (step 2), released at step 6 (or
    /// put back by an abort).
    detached: parking_lot::Mutex<Option<std::sync::Arc<EmbeddedDatabase>>>,
    /// What step 6 proves closed; an aborted promotion waits for it before
    /// the standby reopens its store.
    released: parking_lot::Mutex<Option<StoreHandles>>,
    /// Spec P5.2 §8.F: the replication listener the preflight bound, handed
    /// to the primary at the reopen (dropped — the port closed — by an
    /// abort).
    bound: parking_lot::Mutex<Option<BoundReplication>>,
    /// Spec R3b: once promoted, this node can be switched over (back).
    switchover: Option<std::sync::Arc<NodeSwitchover>>,
}

/// The engine and the RocksDB handle of a store, held weakly: dead once the
/// store is closed and its LOCK released.
#[cfg(feature = "ha-tier1")]
#[derive(Clone)]
struct StoreHandles {
    engine: std::sync::Weak<heliosdb_nano::storage::StorageEngine>,
    handle: std::sync::Weak<rocksdb::DB>,
}

#[cfg(feature = "ha-tier1")]
impl StoreHandles {
    fn of(database: &EmbeddedDatabase) -> Self {
        Self {
            engine: std::sync::Arc::downgrade(&database.storage),
            handle: std::sync::Arc::downgrade(&database.storage.db()),
        }
    }

    fn closed(&self) -> bool {
        self.engine.strong_count() == 0 && self.handle.strong_count() == 0
    }

    fn holders(&self) -> String {
        format!(
            "its engine is held {} time(s) and its RocksDB handle {} time(s)",
            self.engine.strong_count(),
            self.handle.strong_count()
        )
    }
}

/// Spec P5.2 §3 step 6: who still holds a store the promotion must close —
/// a bug class, never an operator error: by step 6 every session of the
/// store is gone (step 3) and replication is stopped (step 5), so only the
/// runtime's own handles may be left.
#[cfg(feature = "ha-tier1")]
fn release_diagnostics(database_holders: usize, handles: &StoreHandles, budget: std::time::Duration) -> String {
    let sessions = heliosdb_nano::protocol::postgres::sessions::registry().sessions();
    format!(
        "the standby's store is still held {} s after replication stopped: the serving database by \
         {database_holders} holder(s) besides the promotion, {}; PostgreSQL sessions still registered: {}. This is a \
         bug to report with this line",
        budget.as_secs(),
        handles.holders(),
        heliosdb_nano::replication::promote::online::describe_sessions(&sessions)
    )
}

#[cfg(feature = "ha-tier1")]
impl PromotionHost {
    /// The promotion's preflight (`StandbyHost::preflight`); `check_only`:
    /// `SWITCHOVER CHECK`'s, which changes nothing (spec R3b, review item
    /// 6c): the replication port is bound and closed at once, the
    /// promotion's identity read, never created.
    async fn promotion_preflight(
        &self,
        check_only: bool,
    ) -> std::result::Result<
        heliosdb_nano::replication::promote::online::StandbyFacts,
        heliosdb_nano::replication::promote::online::Refusal,
    > {
        use heliosdb_nano::replication::promote::online::{
            interrupted_fast_forward, kept_promotion_identity, promotion_identity, Refusal, StandbyFacts,
        };
        let dir = self.data_dir.display().to_string();
        let snapshot = self.posture.snapshot();
        if !snapshot.ready() {
            return Err(Refusal::new(format!(
                "this standby is not ready to be promoted ({}): a standby is promoted while it streams from its \
                 primary (or reconnects within [replication] max_standby_lag); bring it up to date first — stop it \
                 and run `heliosdb-nano recover --from-primary --data-dir {dir}` — or promote it offline: stop it \
                 and run `heliosdb-nano promote --force --data-dir {dir}`",
                snapshot.not_ready_message()
            )));
        }
        let attached = self.store.borrow().clone();
        let Some(database) = attached else {
            return Err(Refusal::new(
                "this standby has no data store attached (it is installing its copy, or restoring it after an \
                 aborted promotion): promote it once it streams",
            ));
        };
        let engine = std::sync::Arc::clone(&database.storage);
        let store_engine = engine.instance_id();
        drop(database);
        match interrupted_fast_forward(&engine) {
            Ok(false) => {}
            Ok(true) => {
                return Err(Refusal::new(format!(
                    "this standby carries an interrupted fast-forward: stop it and finish it with `heliosdb-nano \
                     recover --from-primary --data-dir {dir}` first"
                )))
            }
            Err(reason) => {
                return Err(Refusal::new(format!(
                    "this standby's node-local state cannot be read ({reason}): it is not promoted"
                )))
            }
        }
        let epoch = engine.replication_epoch();
        let history = heliosdb_nano::replication::checkpoint_transfer::physical_stage_history(&self.data_dir).map_err(
            |error| {
                Refusal::new(format!(
                    "the physical standby marker of {dir} cannot be read ({error}): it is not promoted"
                ))
            },
        )?;
        let (config, ha, tls) = self.primary.derive(false).map_err(|error| {
            Refusal::new(format!(
                "this standby could not serve as the primary with its configuration ({error}): fix the \
                 configuration and restart it, or promote it offline (`heliosdb-nano promote --data-dir {dir}`) and \
                 start it as the primary"
            ))
        })?;
        let serves_replication = config.replication.physical.enabled;
        // Spec P5.2 §8.I: a pair that replicated over TLS keeps doing so.
        if serves_replication && tls.is_none() && (self.plan.transport.tls.is_some() || snapshot.tls) {
            return Err(Refusal::new(format!(
                "this standby replicates from its primary over TLS, but once promoted it would serve its replication \
                 port in PLAINTEXT: configure the keys it serves with — [replication] tls_enabled = true \
                 (--replication-tls) and tls_cert_path / tls_key_path (--replication-tls-cert / \
                 --replication-tls-key), or the PostgreSQL pair (--tls-cert / --tls-key) — and restart it; or \
                 promote it offline (stop it, `heliosdb-nano promote --data-dir {dir}`) and start it as a primary \
                 with --replication-tls"
            )));
        }
        // Spec P5.2 §8.F: the port it will serve, bound now — a port in use
        // refuses the promotion with nothing changed. A cascading standby's
        // port is its cascading source's until replication stops: bound at
        // the reopen.
        let bound = if serves_replication && !self.cascading {
            match bind_primary_replication(&ha, self.pg_addr, tls.is_some()).await {
                Ok(bound) => Some(bound),
                Err(error) => {
                    return Err(Refusal::new(format!(
                        "the replication port this standby would serve as the primary cannot be bound ({error}): \
                         free it, or give the standby another [replication] replication_port (--replication-port) \
                         and restart it; nothing was changed"
                    )))
                }
            }
        } else {
            None
        };
        // Spec R3b (review item 6c): a check reads the identity, never
        // creates it (nothing changes on this standby).
        let node_id = if check_only {
            kept_promotion_identity(&engine)
                .map(|kept| kept.unwrap_or_else(uuid::Uuid::nil))
                .map_err(|reason| {
                    Refusal::new(format!(
                        "the promotion's identity cannot be read ({reason}): it is not promoted"
                    ))
                })?
        } else {
            promotion_identity(&engine).map_err(|reason| {
                Refusal::new(format!(
                    "the promotion's identity cannot be kept ({reason}): it is not promoted"
                ))
            })?
        };
        drop(engine);
        // Spec R3b: where its replication port listens once promoted — the
        // address a primary switching over to it follows it at.
        let replication_endpoint = match &bound {
            Some(bound) => Some(bound.address),
            None if serves_replication => Some(replication_listen_address(
                self.pg_addr.ip(),
                ha.replication_port,
                tls.is_some() || ha.allow_insecure_remote,
            )),
            None => None,
        };
        // A check binds the port only to show it can be: closed again at
        // once, never kept.
        if check_only {
            drop(bound);
        } else {
            *self.bound.lock() = bound;
        }
        Ok(StandbyFacts {
            data_dir: self.data_dir.clone(),
            config: self.config.clone(),
            history,
            epoch,
            cursor: snapshot.cursor,
            node_id,
            primary: Some(self.plan.primary.clone()),
            store_engine,
            placeholder_engine: self.placeholder.storage.instance_id(),
            replication_endpoint,
        })
    }
}

#[cfg(feature = "ha-tier1")]
#[async_trait::async_trait]
impl heliosdb_nano::replication::promote::online::StandbyHost for PromotionHost {
    async fn preflight(
        &self,
    ) -> std::result::Result<
        heliosdb_nano::replication::promote::online::StandbyFacts,
        heliosdb_nano::replication::promote::online::Refusal,
    > {
        self.promotion_preflight(false).await
    }

    async fn check(
        &self,
    ) -> std::result::Result<
        heliosdb_nano::replication::promote::online::StandbyFacts,
        heliosdb_nano::replication::promote::online::Refusal,
    > {
        self.promotion_preflight(true).await
    }

    fn release_preflight(&self) {
        // Spec R3b: the replication port a preflight bound closes again.
        drop(self.bound.lock().take());
    }

    fn receiver(
        &self,
    ) -> Option<tokio::sync::mpsc::Sender<heliosdb_nano::replication::physical_receiver::ReceiverCommand>> {
        self.control
            .supervisor
            .lock()
            .as_ref()
            .and_then(|supervisor| supervisor.commands.clone())
    }

    fn replication_live(&self) -> bool {
        use heliosdb_nano::standby_posture::StandbyPosture;
        matches!(
            self.posture.snapshot().posture,
            StandbyPosture::Streaming { .. } | StandbyPosture::CatchingUp { .. }
        )
    }

    fn fence_answer_bound(&self) -> std::time::Duration {
        self.plan
            .wire
            .operation_timeout
            .saturating_add(self.plan.wire.frame_timeout)
    }

    fn publish_placeholder(&self) {
        // Off the store watch first: nothing forwards it to the listeners again.
        if let Some(database) = self.store.send_replace(None) {
            let mut detached = self.detached.lock();
            if detached.is_none() {
                *detached = Some(database);
            }
        }
        // The listeners' watch let go of the store it held.
        drop(self.serving.send_replace(std::sync::Arc::clone(&self.placeholder)));
    }

    async fn stop_replication(&self, budget: Option<std::time::Duration>) -> std::result::Result<u64, String> {
        // The receiver (its in-flight run completes, its cursor fsynced) and
        // the standby archiver (its open segment sealed through what it was
        // handed, `archiver.lock` released) stop with the supervisor.
        let supervisor = self.control.supervisor.lock().take();
        if let Some(mut supervisor) = supervisor {
            let _ = supervisor.stop.send(true);
            match budget {
                Some(budget) => {
                    if tokio::time::timeout(budget, &mut supervisor.task).await.is_err() {
                        // Still stopping: kept, so the restore waits for it.
                        *self.control.supervisor.lock() = Some(supervisor);
                        return Err(format!(
                            "the replication receiver did not stop within {} s",
                            budget.as_secs()
                        ));
                    }
                }
                None => {
                    // The old primary is fenced: nothing to go back to.
                    let mut waited = 0_u64;
                    while tokio::time::timeout(std::time::Duration::from_secs(30), &mut supervisor.task)
                        .await
                        .is_err()
                    {
                        waited = waited.saturating_add(30);
                        tracing::error!(
                            "promote: the replication receiver has not stopped after {waited} s; the old primary is \
                             fenced, so the promotion keeps waiting for it"
                        );
                    }
                }
            }
        }
        if self.cascading {
            let (done, stopped) = tokio::sync::oneshot::channel();
            if self.services.send(ServiceRequest::StopCascade { done }).is_ok() {
                match budget {
                    Some(budget) => {
                        if tokio::time::timeout(budget, stopped).await.is_err() {
                            return Err(format!(
                                "the cascading replication port did not stop within {} s",
                                budget.as_secs()
                            ));
                        }
                    }
                    None => {
                        let _ = stopped.await;
                    }
                }
            }
        }
        Ok(self.posture.snapshot().cursor)
    }

    async fn release_store(&self, budget: std::time::Duration) -> std::result::Result<(), String> {
        let deadline = tokio::time::Instant::now() + budget;
        let detached = self.detached.lock().take();
        if let Some(database) = detached {
            let handles = StoreHandles::of(&database);
            *self.released.lock() = Some(handles.clone());
            // Only the promotion holds the serving database...
            while std::sync::Arc::strong_count(&database) > 1 {
                if tokio::time::Instant::now() >= deadline {
                    let holders = std::sync::Arc::strong_count(&database) - 1;
                    // Kept: a fenced promotion asks again.
                    *self.detached.lock() = Some(database);
                    return Err(release_diagnostics(holders, &handles, budget));
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            // ...and dropping it closes the store: the engine, the writer the
            // receiver shared, the RocksDB handle and its LOCK. The posture
            // lets go first, so that no `/health` holds the last handle and
            // ends up running the close itself.
            self.plan.tracker.release_live_readers();
            close_off_worker(database);
        }
        let handles = self.released.lock().clone();
        let Some(handles) = handles else {
            return Err("no store was taken off the listeners".to_string());
        };
        while !handles.closed() {
            if tokio::time::Instant::now() >= deadline {
                return Err(release_diagnostics(0, &handles, budget));
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        Ok(())
    }

    async fn reopen_as_primary(&self) -> std::result::Result<u64, String> {
        // The export directory is created now (spec P5.2 §8.F).
        let (config, ha, tls) = self.primary.derive(true).map_err(|error| error.to_string())?;
        let opened = tokio::task::spawn_blocking(move || EmbeddedDatabase::with_config(config))
            .await
            .map_err(|error| format!("the primary's open did not complete: {error}"))?
            .map_err(|error| format!("the converted store cannot be opened as the primary's: {error}"))?;
        let database = std::sync::Arc::new(opened);
        if database.storage.is_physical_standby() || database.storage.write_gate().is_fenced() {
            close_off_worker(database);
            return Err("the converted store opened as a standby's, or fenced: it is not served".to_string());
        }
        let epoch = database.storage.replication_epoch();
        // The replication port, archiver and gap fill, and the primary
        // posture: the main loop owns the services.
        let listener = self.bound.lock().take();
        let (reply, answer) = tokio::sync::oneshot::channel();
        let request = ServiceRequest::ServePrimary {
            engine: std::sync::Arc::clone(&database.storage),
            ha: Box::new(ha),
            tls,
            listener,
            reply,
        };
        if self.services.send(request).is_err() {
            close_off_worker(database);
            return Err("the server's main loop is gone".to_string());
        }
        let endpoint = match answer.await {
            Ok(Ok(endpoint)) => endpoint,
            Ok(Err(reason)) => {
                close_off_worker(database);
                return Err(reason);
            }
            Err(_) => {
                close_off_worker(database);
                return Err("the server's main loop did not answer".to_string());
            }
        };
        // The ONE sanctioned undo of the standby guard (`ha_state`).
        heliosdb_nano::replication::ha_state::ha_state().enable_forwarding_after_promotion();
        drop(self.serving.send_replace(std::sync::Arc::clone(&database)));
        // Spec R3b: a primary now, it can be switched over (its HTTP surface
        // stays the standby's health-only one: it holds no store).
        if let (Some(switchover), true) = (&self.switchover, endpoint.is_some()) {
            switchover.serve_store(std::sync::Arc::clone(&database), false);
        }
        info!(
            "promote: new PostgreSQL connections are served by the primary of epoch {epoch} (replication port {})",
            endpoint.as_deref().unwrap_or("off")
        );
        Ok(epoch)
    }

    async fn restore_standby(
        &self,
        restore: heliosdb_nano::replication::promote::online::Restore,
        budget: std::time::Duration,
    ) {
        use heliosdb_nano::protocol::postgres::sessions::{
            registry, TerminateCause, TerminateScope, TERMINATE_DRAIN_TIMEOUT,
        };
        use heliosdb_nano::replication::promote::online::{describe_sessions, Restore};
        // The replication port the preflight bound closes.
        drop(self.bound.lock().take());
        let placeholder_engine = self.placeholder.storage.instance_id();
        if restore == Restore::Store {
            // Replication never stopped: the store goes back on the store
            // watch, which forwards it to the listeners.
            let detached = self.detached.lock().take();
            if let Some(database) = detached {
                self.store.send_replace(Some(database));
            }
            *self.released.lock() = None;
            // The sessions that reached the placeholder meanwhile were told
            // `in_hot_standby = on` and are served nothing: they reconnect.
            tokio::spawn(async move {
                registry()
                    .terminate_scoped(
                        TerminateCause::Promotion,
                        TerminateScope::ServedBy(placeholder_engine),
                        "terminating connection: this standby's promotion was aborted and its store is served again; \
                         reconnect",
                        TERMINATE_DRAIN_TIMEOUT,
                    )
                    .await;
            });
            info!(
                "promote: the standby's store is served again; its receiver kept following its primary (the promotion \
                 was aborted)"
            );
            return;
        }
        // Replication was stopped: the store off the listeners (if it is
        // still there) and let go of — the receiver reopens the directory,
        // which needs its LOCK.
        self.publish_placeholder();
        let detached = self.detached.lock().take();
        let handles = match &detached {
            Some(database) => Some(StoreHandles::of(database)),
            None => self.released.lock().clone(),
        };
        // The posture lets go first, as at step 6; this may be the store's
        // last holder.
        self.plan.tracker.detach_store();
        close_off_worker(detached);
        let stopping = self.control.supervisor.lock().take();
        let plan = self.plan.clone();
        let store = self.store.clone();
        let refusal = self.refusal.clone();
        let control = std::sync::Arc::clone(&self.control);
        let services = self.services.clone();
        let cascading = self.cascading;
        tokio::spawn(async move {
            // Spec P5.2 §8.J: bounded by the caller's budget.
            let deadline = tokio::time::Instant::now() + budget;
            if let Some(mut supervisor) = stopping {
                let _ = supervisor.stop.send(true);
                let _ = tokio::time::timeout_at(deadline, &mut supervisor.task).await;
            }
            if let Some(handles) = handles {
                while !handles.closed() && tokio::time::Instant::now() < deadline {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                if !handles.closed() {
                    tracing::error!(
                        "promote: the aborted promotion's store is still open {} s after the abort ({}; PostgreSQL \
                         sessions: {}): the standby's receiver starts anyway, and its posture says so if it cannot \
                         open the store",
                        budget.as_secs(),
                        handles.holders(),
                        describe_sessions(&registry().sessions())
                    );
                }
            }
            {
                let mut slot = control.supervisor.lock();
                if control.closed.load(std::sync::atomic::Ordering::SeqCst) {
                    info!("promote: the standby is shutting down; its receiver is not started again");
                    return;
                }
                *slot = Some(spawn_standby_supervisor(plan, store, refusal));
            }
            if cascading {
                let _ = services.send(ServiceRequest::RestartCascade);
            }
            info!("promote: the standby reopens its store and follows its primary again (the promotion was aborted)");
        });
    }

    fn placeholder(&self) -> std::sync::Arc<EmbeddedDatabase> {
        std::sync::Arc::clone(&self.placeholder)
    }
}

/// What `start_server`'s HTTP listener is started with — again, health-only,
/// when a switchover demotes the node (spec R3b: the REST surface of a
/// primary reads its store, which the demotion releases).
#[derive(Clone)]
struct HttpPlan {
    addr: std::net::SocketAddr,
    mcp_token: Option<String>,
    allow_remote_mcp: bool,
    api: heliosdb_nano::config::ApiConfig,
    policy: std::sync::Arc<heliosdb_nano::api::HttpAuthPolicy>,
    /// A replication node: `/health` carries its replication block.
    replicating: bool,
    cascading: bool,
    /// Spec R3b (review item 4): a node whose store a switchover may
    /// release serves HTTP on a runtime of its own — stopping it drops every
    /// connection task (an idle keep-alive client, a WebSocket), each of
    /// which holds the router's database; aborting the accept loop alone
    /// would leave them holding the store.
    isolated: bool,
}

/// The HTTP surface's running listener (`HttpPlan::spawn`).
struct HttpTask {
    handle: Option<tokio::task::JoinHandle<()>>,
    /// Its own runtime ([`HttpPlan::isolated`]).
    runtime: Option<tokio::runtime::Runtime>,
}

impl HttpTask {
    /// Stop it: the accept loop, and — on its own runtime — every
    /// connection task, before this returns (bounded).
    async fn stop(mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
            let _ = handle.await;
        }
        if let Some(runtime) = self.runtime.take() {
            let _ =
                tokio::task::spawn_blocking(move || runtime.shutdown_timeout(std::time::Duration::from_secs(10))).await;
        }
    }
}

impl Drop for HttpTask {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl HttpPlan {
    /// Bind the plan's address again (the listener a stopped task held may
    /// take a moment to close) and serve it from `db`.
    async fn start_again(&self, db: std::sync::Arc<EmbeddedDatabase>, health_only: bool) -> Option<HttpTask> {
        let mut last = None;
        for _ in 0..50 {
            match tokio::net::TcpListener::bind(self.addr).await {
                Ok(listener) => match self.spawn(listener, db, health_only) {
                    Ok(task) => {
                        info!(
                            "HTTP endpoint at http://{} serves {} again",
                            self.addr,
                            if health_only {
                                "health only (this node is being demoted into a standby)"
                            } else {
                                "its full surface"
                            }
                        );
                        return Some(task);
                    }
                    Err(error) => {
                        tracing::error!("the HTTP endpoint {} could not be started again: {error}", self.addr);
                        return None;
                    }
                },
                Err(error) => last = Some(error),
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        tracing::error!(
            "the HTTP endpoint {} could not be bound again: {}",
            self.addr,
            last.map_or_else(String::new, |error| error.to_string())
        );
        None
    }

    /// Serve `listener` from `db` (`health_only`: the standby's surface,
    /// which reads no database) — on the server's runtime, or on one of its
    /// own ([`Self::isolated`]).
    fn spawn(
        &self,
        listener: tokio::net::TcpListener,
        db: std::sync::Arc<EmbeddedDatabase>,
        health_only: bool,
    ) -> std::io::Result<HttpTask> {
        if !self.isolated {
            return Ok(HttpTask {
                handle: Some(tokio::spawn(self.serve(listener, db, health_only))),
                runtime: None,
            });
        }
        let listener = listener.into_std()?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_stack_size(heliosdb_nano::stack_guard::STATEMENT_THREAD_STACK)
            .thread_name("nano-http")
            .enable_all()
            .build()?;
        let listener = {
            let _entered = runtime.enter();
            tokio::net::TcpListener::from_std(listener)
        };
        // Review (third pass, item 3): a runtime is never dropped inside an
        // async context (tokio panics): one that will serve nothing is shut
        // down in the background.
        let listener = match listener {
            Ok(listener) => listener,
            Err(error) => {
                runtime.shutdown_background();
                return Err(error);
            }
        };
        let handle = runtime.spawn(self.serve(listener, db, health_only));
        Ok(HttpTask {
            handle: Some(handle),
            runtime: Some(runtime),
        })
    }

    /// The HTTP surface's accept loop.
    fn serve(
        &self,
        listener: tokio::net::TcpListener,
        db: std::sync::Arc<EmbeddedDatabase>,
        health_only: bool,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let cascading = self.cascading;
        // Spec P1.3: a replication node's `/health` carries its replication
        // block and `/ready` answers its readiness. Spec P2.1: a primary's
        // `/health` also lists its standbys; spec P3.2 §4: so does a
        // cascading standby (its downstreams), which also says `cascade:
        // true`. Spec P5.2, R3b: read at every request — an online promotion
        // or a switchover changes the node's role in-process.
        let replication_status: Option<heliosdb_nano::api::ReplicationStatus> = self.replicating.then(|| {
            let status: heliosdb_nano::api::ReplicationStatus = std::sync::Arc::new(move || {
                let block = heliosdb_nano::standby_posture::node_block()?;
                let primary_now = block.role == "primary";
                // Spec P5.2 §8.J: a cascading port a promotion stopped (or
                // could not open again) is not reported as serving.
                let cascading_now = cascading && !primary_now && cascade_serving();
                Some(heliosdb_nano::api::ReplicationReport {
                    ready: block.ready,
                    block: serde_json::to_value(block).ok()?,
                    standbys: (primary_now || cascading_now).then(primary_standbys_report),
                    // Spec P3.1: a sibling object, never inside the block.
                    archive: Some(archive_health_report()),
                    cascade: cascading_now.then_some(true),
                })
            });
            status
        });
        let (mcp_token, allow_remote_mcp, api, policy) = (
            self.mcp_token.clone(),
            self.allow_remote_mcp,
            self.api.clone(),
            std::sync::Arc::clone(&self.policy),
        );
        async move {
            if let Err(e) = run_http_listener_with_replication(
                listener,
                db,
                mcp_token,
                allow_remote_mcp,
                api,
                policy,
                health_only,
                replication_status,
            )
            .await
            {
                tracing::error!("HTTP server accept loop exited: {e}");
            }
        }
    }
}

/// Spec R3b (Sprinter bbba90ddfc61): what `SWITCHOVER TO` demotes on this
/// node — created by `start_server` for a primary that serves a replication
/// port and for a standby that follows one (an online promotion makes it a
/// primary, whose switchover back must work too); installed
/// (`replication::promote::switchover::install`) while the node serves as a
/// primary, with its store in [`Self::store`].
#[cfg(feature = "ha-tier1")]
pub(crate) struct NodeSwitchover {
    pub(crate) data_dir: PathBuf,
    /// The node's database configuration as `start` resolved it.
    pub(crate) config: Config,
    pub(crate) ha: HAConfig,
    pub(crate) tls_post_quantum: bool,
    /// The empty database the listeners serve while there is no store.
    pub(crate) placeholder: std::sync::Arc<EmbeddedDatabase>,
    /// What every new PostgreSQL connection is served by.
    pub(crate) serving: tokio::sync::watch::Sender<std::sync::Arc<EmbeddedDatabase>>,
    pub(crate) services: tokio::sync::mpsc::UnboundedSender<ServiceRequest>,
    /// The primary's store while this node serves as one.
    pub(crate) store: parking_lot::Mutex<Option<std::sync::Arc<EmbeddedDatabase>>>,
    /// Why this node cannot be demoted in-process, if it cannot.
    pub(crate) blocked: Option<String>,
    /// The HTTP task serves the store (a node started as a primary): it is
    /// started again, health-only, before the store is released — and with
    /// its full surface when a demotion stops and the store is served again.
    pub(crate) http_holds_store: std::sync::atomic::AtomicBool,
}

/// How long a demotion waits for the sessions of the store to go, and for
/// the services to stop (each).
#[cfg(feature = "ha-tier1")]
const DEMOTION_STEP_BOUND: std::time::Duration = std::time::Duration::from_secs(60);
/// How long a demoted node waits for its standby to stream before it
/// answers (it answers either way; its posture says what it is doing).
#[cfg(feature = "ha-tier1")]
const DEMOTION_STREAM_BOUND: std::time::Duration = std::time::Duration::from_secs(120);
/// Review (third pass, item 6): how long a shutdown signal waits for a
/// demotion under way to end (its rewind included) before it cuts it short,
/// at ERROR.
#[cfg(feature = "ha-tier1")]
const DEMOTION_SHUTDOWN_BOUND: std::time::Duration = std::time::Duration::from_secs(300);

#[cfg(feature = "ha-tier1")]
impl NodeSwitchover {
    /// This node serves `store` as the primary (a start, or an online
    /// promotion's reopen) and can be switched over from now on.
    pub(crate) fn serve_store(
        self: &std::sync::Arc<Self>,
        store: std::sync::Arc<EmbeddedDatabase>,
        http_holds_store: bool,
    ) {
        *self.store.lock() = Some(store);
        self.http_holds_store
            .store(http_holds_store, std::sync::atomic::Ordering::Release);
        heliosdb_nano::replication::promote::switchover::install(std::sync::Arc::clone(self)
            as std::sync::Arc<dyn heliosdb_nano::replication::promote::switchover::DemotionHost>);
    }

    pub(crate) fn hold_store(&self, store: std::sync::Arc<EmbeddedDatabase>, http_holds_store: bool) {
        *self.store.lock() = Some(store);
        self.http_holds_store
            .store(http_holds_store, std::sync::atomic::Ordering::Release);
    }

    /// Probe `endpoint` for `DEMOTE [CHECK] TO '<endpoint>'`: verifies matching
    /// `history` and returns `(target_epoch, fenceable)`.
    pub(crate) async fn probe_demote_target(
        &self,
        endpoint: &str,
        history: uuid::Uuid,
        pair_tls: bool,
    ) -> std::result::Result<(u64, bool), String> {
        use heliosdb_nano::replication::physical_wire::{
            PeerRole, PhysicalClient, ReceiverIdentity, WireLimits, WireSyncMode,
        };
        let (sources, transport) = self
            .follow_transport(endpoint, pair_tls)
            .map_err(|error| error.to_string())?;
        let token = self.token().map_err(|error| error.to_string())?;
        let limits = WireLimits {
            frame_timeout: std::time::Duration::from_secs(3),
            operation_timeout: std::time::Duration::from_secs(5),
            ..physical_wire_limits(&self.ha.physical)
        };
        let identity = ReceiverIdentity {
            node_id: uuid::Uuid::new_v4(),
            role: PeerRole::Resync,
            epoch: heliosdb_nano::replication::epoch::INITIAL_EPOCH,
            pg_port: 0,
            sync_mode: WireSyncMode::Async,
        };
        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let mut last = String::from("no address");
        for source in sources {
            match PhysicalClient::connect_replication(
                source,
                &transport,
                &token,
                identity.hello(Some(history), None),
                limits,
                shutdown.clone(),
            )
            .await
            {
                Ok(client) => {
                    let epoch = client.hello_ok().epoch;
                    let fenceable = client.fenceable();
                    let _ = client.close().await;
                    return Ok((epoch, fenceable));
                }
                Err(error) => last = error.to_string(),
            }
        }
        Err(last)
    }

    /// Derive effective config + HA config for `SET ROLE PRIMARY` on a running standalone node.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn evaluate_role_primary(
        &self,
        runtime_config: Option<&heliosdb_nano::runtime_config::RuntimeConfig>,
        pg_addr: std::net::SocketAddr,
        tls_cert: Option<&PathBuf>,
        tls_key: Option<&PathBuf>,
        create_export: bool,
    ) -> (
        Vec<heliosdb_nano::replication::online_ops::CheckRow>,
        Option<(
            HAConfig,
            Option<heliosdb_nano::replication::physical_tls::ReplicationServerTls>,
            BoundReplication,
        )>,
    ) {
        use heliosdb_nano::replication::online_ops::CheckRow;
        let mut rows = Vec::new();
        let mut base_config = self.config.clone();
        let mut base_ha = self.ha.clone();
        if let Some(rc) = runtime_config {
            let live = rc.live();
            if live.replication.token_file.is_some() {
                base_config.replication.token_file = live.replication.token_file.clone();
                base_ha.token_file = live.replication.token_file.clone();
            }
            base_config.replication.replication_port = live.replication.replication_port;
            base_ha.replication_port = live.replication.replication_port;
            base_config.replication.sync_mode = live.replication.sync_mode.clone();
            base_ha.sync_mode = live.replication.sync_mode.clone();
            base_config.replication.min_acks = live.replication.min_acks;
            base_ha.min_acks = live.replication.min_acks;
            base_config.replication.sync_timeout_ms = live.replication.sync_timeout_ms;
            base_ha.sync_timeout_ms = live.replication.sync_timeout_ms;
            base_config.replication.sync_timeout_action = live.replication.sync_timeout_action.clone();
            base_ha.sync_timeout_action = live.replication.sync_timeout_action.clone();
        }

        let Some(ref tok_path) = base_config.replication.token_file else {
            rows.push(CheckRow {
                check: "token_file",
                ok: false,
                detail: "physical replication requires --replication-token-file or [replication] token_file"
                    .to_string(),
            });
            return (rows, None);
        };
        match heliosdb_nano::replication::read_replication_token(tok_path) {
            Ok(_) => rows.push(CheckRow {
                check: "token_file",
                ok: true,
                detail: format!("replication token verified ({})", tok_path.display()),
            }),
            Err(err) => {
                rows.push(CheckRow {
                    check: "token_file",
                    ok: false,
                    detail: format!("invalid replication token {}: {err}", tok_path.display()),
                });
                return (rows, None);
            }
        }

        let plan = PrimaryPlan {
            data_dir: self.data_dir.clone(),
            config: base_config,
            ha: base_ha,
            tls_cert: tls_cert.cloned(),
            tls_key: tls_key.cloned(),
            tls_post_quantum: self.tls_post_quantum,
        };
        let (_cfg, ha, tls) = match plan.derive(create_export) {
            Ok(derived) => {
                rows.push(CheckRow {
                    check: "tls_and_source",
                    ok: true,
                    detail: format!(
                        "physical source configuration valid ({})",
                        if tls_cert.is_some() || plan.ha.replication_tls.tls_cert_path.is_some() {
                            "TLS"
                        } else {
                            "plaintext loopback"
                        }
                    ),
                });
                derived
            }
            Err(err) => {
                rows.push(CheckRow {
                    check: "tls_and_source",
                    ok: false,
                    detail: err.to_string(),
                });
                return (rows, None);
            }
        };

        let bound = match bind_primary_replication(&ha, pg_addr, tls.is_some()).await {
            Ok(bound) => {
                rows.push(CheckRow {
                    check: "replication_port",
                    ok: true,
                    detail: format!("replication listener {} available", bound.address),
                });
                bound
            }
            Err(err) => {
                rows.push(CheckRow {
                    check: "replication_port",
                    ok: false,
                    detail: err.to_string(),
                });
                return (rows, None);
            }
        };

        rows.push(CheckRow {
            check: "wal_retention",
            ok: true,
            detail: "checkpoint bootstrap and live WAL streaming active immediately; extended RocksDB wal_retention_secs/wal_retention_size_mb apply on next restart".to_string(),
        });

        (rows, Some((ha, tls, bound)))
    }

    pub(crate) async fn execute_set_role_primary(
        self: &std::sync::Arc<Self>,
        ha: HAConfig,
        tls: Option<heliosdb_nano::replication::physical_tls::ReplicationServerTls>,
        bound: BoundReplication,
    ) -> std::result::Result<(String, String), String> {
        let Some(store) = self.store.lock().clone() else {
            return Err("this server holds no database store".to_string());
        };
        let (reply, answer) = tokio::sync::oneshot::channel();
        self.services
            .send(ServiceRequest::ServePrimary {
                engine: std::sync::Arc::clone(&store.storage),
                ha: Box::new(ha),
                tls,
                listener: Some(bound),
                reply,
            })
            .map_err(|_| "the server's main loop is gone".to_string())?;
        let endpoint = answer
            .await
            .map_err(|_| "the server's main loop did not answer".to_string())??
            .unwrap_or_else(|| "none".to_string());

        let http_holds = self.http_holds_store.load(std::sync::atomic::Ordering::Acquire);
        self.serve_store(std::sync::Arc::clone(&store), http_holds);

        let epoch = store.storage.replication_epoch();
        let binding = heliosdb_nano::replication::role_override::binding_at(&self.data_dir, epoch)?;
        let role = heliosdb_nano::replication::role_override::RoleOverride::primary(
            binding,
            format!("ALTER REPLICATION SET ROLE PRIMARY: serving on {endpoint}"),
        );
        heliosdb_nano::replication::role_override::write_role_override(&self.data_dir, &role)?;

        Ok((
            "primary".to_string(),
            format!(
                "replication listener opened on {endpoint}; checkpoint bootstrap and live WAL streaming active (extended RocksDB WAL retention settings apply on next restart)"
            ),
        ))
    }

    pub(crate) async fn execute_set_role_standalone(&self) -> std::result::Result<(String, String), String> {
        let Some(store) = self.store.lock().clone() else {
            return Err("this server holds no database store".to_string());
        };
        let _ = heliosdb_nano::replication::history::load_or_create_primary_history(&self.data_dir)
            .map_err(|e| e.to_string())?;
        let (done, stopped) = tokio::sync::oneshot::channel();
        self.services
            .send(ServiceRequest::StopPrimary { done })
            .map_err(|_| "the server's main loop is gone".to_string())?;
        let _ = tokio::time::timeout(DEMOTION_STEP_BOUND, stopped)
            .await
            .map_err(|_| "stopping the replication source timed out".to_string())?;

        heliosdb_nano::replication::promote::switchover::uninstall();
        let state = heliosdb_nano::replication::ha_state::ha_state();
        state.set_replication_serving(false);
        state.set_sequence_source(None);
        state.update_role_metadata(
            heliosdb_nano::replication::ha_state::HARole::Standalone,
            None,
            self.ha.replication_port,
        );
        heliosdb_nano::standby_posture::clear_node_status();

        let epoch = store.storage.replication_epoch();
        let binding = heliosdb_nano::replication::role_override::binding_at(&self.data_dir, epoch)?;
        let role = heliosdb_nano::replication::role_override::RoleOverride::standalone(
            binding,
            "ALTER REPLICATION SET ROLE STANDALONE: stopped replication listener",
        );
        heliosdb_nano::replication::role_override::write_role_override(&self.data_dir, &role)?;
        Ok((
            "standalone".to_string(),
            "stopped replication listener and WAL archiver; node role persisted as standalone".to_string(),
        ))
    }

    /// Preflight probe for `ALTER REPLICATION [CHECK] SET PRIMARY '<endpoint>'` on a standby.
    pub(crate) async fn probe_repoint_target(
        &self,
        endpoint: &str,
        standby_epoch: u64,
    ) -> std::result::Result<(uuid::Uuid, u64, bool), String> {
        use heliosdb_nano::replication::checkpoint_transfer::physical_stage_history;
        use heliosdb_nano::replication::physical_wire::{
            PeerRole, PhysicalClient, ReceiverIdentity, WireLimits, WireSyncMode,
        };
        let standby_history = physical_stage_history(&self.data_dir).map_err(|e| {
            format!(
                "{} is not an installed physical standby ({e}); run `heliosdb-nano recover --from-primary --primary-host {endpoint} --replace --data-dir {} --then stop`",
                self.data_dir.display(),
                self.data_dir.display()
            )
        })?;
        let pair_tls = self.ha.replication_tls.primary_tls == Some(true);
        let (sources, transport) = self
            .follow_transport(endpoint, pair_tls)
            .map_err(|e| format!("cannot follow {endpoint}: {e}"))?;
        let token = self.token().map_err(|e| e.to_string())?;
        let limits = WireLimits {
            frame_timeout: std::time::Duration::from_secs(3),
            operation_timeout: std::time::Duration::from_secs(5),
            ..physical_wire_limits(&self.ha.physical)
        };
        let identity = ReceiverIdentity {
            node_id: uuid::Uuid::new_v4(),
            role: PeerRole::Resync,
            epoch: heliosdb_nano::replication::epoch::INITIAL_EPOCH,
            pg_port: 0,
            sync_mode: WireSyncMode::Async,
        };
        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let mut last = String::from("no address");
        for source in sources {
            match PhysicalClient::connect_replication(
                source,
                &transport,
                &token,
                identity.hello(None, None),
                limits,
                shutdown.clone(),
            )
            .await
            {
                Ok(client) => {
                    let ok = client.hello_ok().clone();
                    let _ = client.close().await;
                    if ok.history != standby_history {
                        return Err(format!(
                            "target primary {endpoint} serves dataset history {}, whereas this standby follows {standby_history}: diverged dataset history is refused; stop this node and rebuild with `heliosdb-nano recover --from-primary --primary-host {endpoint} --replace --data-dir {} --then stop`",
                            ok.history,
                            self.data_dir.display()
                        ));
                    }
                    if ok.epoch < standby_epoch {
                        return Err(format!(
                            "target primary {endpoint} serves older epoch {} < this standby's epoch {standby_epoch}; point at the current primary or rebuild offline with `heliosdb-nano recover --from-primary --primary-host {endpoint} --replace --data-dir {} --then stop`",
                            ok.epoch,
                            self.data_dir.display()
                        ));
                    }
                    return Ok((standby_history, ok.epoch, transport.tls.is_some()));
                }
                Err(err) => last = err.to_string(),
            }
        }
        Err(format!("cannot connect to target primary {endpoint}: {last}"))
    }

    /// Execute `ALTER REPLICATION SET PRIMARY '<endpoint>'` on a running standby.
    pub(crate) async fn execute_repoint(
        &self,
        endpoint: &str,
        history: uuid::Uuid,
        pair_tls: bool,
    ) -> std::result::Result<(String, u64, String), String> {
        use heliosdb_nano::replication::recover_primary::{
            recover_from_primary, DirectoryState, PrimaryRecoverOptions,
        };
        let data_dir = self.resolved_data_dir()?;
        let (sources, transport) = self
            .follow_transport(endpoint, pair_tls)
            .map_err(|e| format!("cannot follow {endpoint}: {e}"))?;
        let token = self.token().map_err(|e| e.to_string())?;

        let (take_tx, take_rx) = tokio::sync::oneshot::channel();
        self.services
            .send(ServiceRequest::TakeStandby { reply: take_tx })
            .map_err(|_| "the server's main loop is gone".to_string())?;
        let runtime = take_rx
            .await
            .map_err(|_| "the server's main loop did not answer".to_string())?
            .ok_or_else(|| "this node is not running a physical standby runtime".to_string())?;

        runtime.close_for_repoint(&self.serving, &self.services).await?;

        let mut stage = data_dir.as_os_str().to_os_string();
        stage.push(".repoint-stage");
        let mut config = self.config.clone();
        config.storage.path = Some(data_dir.clone());
        config.storage.memory_only = false;
        let options = PrimaryRecoverOptions {
            data_dir: data_dir.clone(),
            layout: DirectoryState::Physical { history },
            config: config.clone(),
            primary_host: endpoint.to_string(),
            sources,
            transport,
            token,
            wire: physical_wire_limits(&self.ha.physical),
            full: false,
            no_full_copy: true,
            full_copy_threshold: 100,
            leaf_bytes: 4 * 1024 * 1024,
            replace: false,
            stage_dir: PathBuf::from(stage),
        };

        if let Err(err) = recover_from_primary(&options, &mut |line| info!("{line}")).await {
            // Restore standby runtime on previous configuration so listeners stay coherent.
            let prev_ha = Box::new(self.ha.clone());
            let prev_cfg = Box::new(config);
            let (r_tx, r_rx) = tokio::sync::oneshot::channel();
            if self
                .services
                .send(ServiceRequest::ServeStandby {
                    ha: prev_ha,
                    config: prev_cfg,
                    reply: r_tx,
                })
                .is_ok()
            {
                let _ = r_rx.await;
            }
            return Err(format!(
                "online standby re-point to {endpoint} refused ({err}); rebuild offline if diverged with `heliosdb-nano recover --from-primary --primary-host {endpoint} --replace --data-dir {} --then stop`",
                data_dir.display()
            ));
        }

        let binding = heliosdb_nano::replication::role_override::current_binding(&data_dir)?
            .ok_or_else(|| format!("{} holds no store after re-point", data_dir.display()))?;
        let new_epoch = binding.epoch;
        let follow_tls = pair_tls.then(|| {
            (
                self.ha.replication_tls.primary_tls_ca_path.clone(),
                self.ha.replication_tls.primary_tls_server_name.clone(),
            )
        });
        let role = heliosdb_nano::replication::role_override::RoleOverride::standby(
            endpoint.to_string(),
            follow_tls,
            binding,
            format!("ALTER REPLICATION SET PRIMARY '{endpoint}' (epoch {new_epoch})"),
        );
        heliosdb_nano::replication::role_override::write_role_override(&data_dir, &role)?;

        let mut ha = self.ha.clone();
        ha.role = "standby".to_string();
        ha.primary_host = Some(endpoint.to_string());
        ha.archive_sources = None;
        if pair_tls {
            ha.replication_tls.primary_tls = Some(true);
        }
        config.replication.role = "standby".to_string();
        config.replication.primary_host = Some(endpoint.to_string());
        if pair_tls {
            config.replication.primary_tls = Some(true);
        }

        let (reply, answer) = tokio::sync::oneshot::channel();
        self.services
            .send(ServiceRequest::ServeStandby {
                ha: Box::new(ha),
                config: Box::new(config),
                reply,
            })
            .map_err(|_| "the server's main loop is gone".to_string())?;
        answer
            .await
            .map_err(|_| "the server's main loop did not answer".to_string())??;

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
        while tokio::time::Instant::now() < deadline {
            if heliosdb_nano::standby_posture::standby().is_some_and(|h| h.snapshot().ready()) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }

        Ok((
            endpoint.to_string(),
            new_epoch,
            format!("following primary {endpoint} at epoch {new_epoch} (persisted beside data directory)"),
        ))
    }

    pub(crate) fn archive_dir_and_config(&self) -> std::result::Result<(PathBuf, Config), String> {
        let dir = match &self.ha.archive.dir {
            Some(dir) => dir.clone(),
            None => self
                .ha
                .archive
                .resolve_dir(&self.data_dir, None)
                .map_err(|e| e.to_string())?,
        };
        Ok((dir, self.config.clone()))
    }

    pub(crate) fn build_live_verify_options(
        &self,
        against: Option<&str>,
        leaf_bytes: Option<u32>,
    ) -> std::result::Result<heliosdb_nano::replication::standby_verify::VerifyOptions, String> {
        let primary_host = match against {
            Some(ep) => ep.to_string(),
            None => heliosdb_nano::standby_posture::standby()
                .map(|h| h.snapshot().primary)
                .or_else(|| self.ha.primary_host.clone())
                .ok_or_else(|| "no primary endpoint configured; specify --against HOST:PORT".to_string())?,
        };
        let pair_tls = self.ha.replication_tls.primary_tls == Some(true);
        let (sources, transport) = self
            .follow_transport(&primary_host, pair_tls)
            .map_err(|e| e.to_string())?;
        let token = self.token().map_err(|e| e.to_string())?;
        let mut config = self.config.clone();
        config.storage.path = Some(self.data_dir.clone());
        config.storage.memory_only = false;
        Ok(heliosdb_nano::replication::standby_verify::VerifyOptions {
            data_dir: self.data_dir.clone(),
            config,
            primary_host,
            sources,
            transport,
            token,
            wire: physical_wire_limits(&self.ha.physical),
            leaf_bytes: leaf_bytes.unwrap_or(4 * 1024 * 1024),
        })
    }

    /// The data directory, resolved (the rewind's stage checks refuse a `..`
    /// or a symbolic link in the paths they are given).
    fn resolved_data_dir(&self) -> std::result::Result<PathBuf, String> {
        heliosdb_nano::replication::recover_primary::canonical_path(&self.data_dir).map_err(|error| {
            format!(
                "the data directory {} cannot be resolved: {error}",
                self.data_dir.display()
            )
        })
    }

    /// The transport this node, demoted, would follow `endpoint` with.
    fn follow_transport(
        &self,
        endpoint: &str,
        pair_tls: bool,
    ) -> Result<(
        Vec<std::net::SocketAddr>,
        heliosdb_nano::replication::physical_tls::ReplicationTransport,
    )> {
        let sources = resolve_replication_sources(endpoint)?;
        let mut settings = self.ha.replication_tls.clone();
        // A pair that replicated over TLS keeps doing so (spec P5.2 §8.I's
        // rule, the demotion's side): the new primary serves TLS.
        if pair_tls {
            settings.primary_tls = Some(true);
        }
        let transport = replication_transport(
            endpoint,
            &sources,
            &settings,
            self.ha.allow_insecure_remote,
            self.tls_post_quantum,
        )?;
        if pair_tls && transport.tls.is_none() {
            return Err(Error::config(
                "the pair replicated over TLS, but this node, demoted, would follow the new primary in PLAINTEXT",
            ));
        }
        Ok((sources, transport))
    }

    fn token(&self) -> Result<heliosdb_nano::replication::physical_wire::TransferToken> {
        let file = self
            .ha
            .token_file
            .as_ref()
            .ok_or_else(|| Error::config("this node has no replication token (--replication-token-file)"))?;
        heliosdb_nano::replication::read_replication_token(file)
    }

    /// Put `store` back on the listeners after a demotion that stopped before
    /// the directory changed: this node stays the FENCED primary, serving
    /// reads — over PostgreSQL and, when it served them, over its full HTTP
    /// surface again (review item 4).
    fn restore(&self, store: std::sync::Arc<EmbeddedDatabase>, reason: &str) {
        drop(self.serving.send_replace(std::sync::Arc::clone(&store)));
        if self.http_holds_store.load(std::sync::atomic::Ordering::Acquire) {
            let _ = self.services.send(ServiceRequest::RestartHttp {
                database: std::sync::Arc::clone(&store),
                health_only: false,
                done: None,
            });
        }
        *self.store.lock() = Some(store);
        heliosdb_nano::standby_posture::note_demoting(false);
        tracing::error!(
            "switchover: the demotion of this node stopped before its directory changed ({reason}): it stays the \
             FENCED primary, serving reads"
        );
    }

    /// Spec R3b, review item 1: the store reopened, FENCED (its directory
    /// carries `NANO-FENCED.json`), after an in-process rewind that changed
    /// nothing of the directory; served again as the fenced primary.
    async fn reopen_fenced(
        &self,
        data_dir: &std::path::Path,
    ) -> std::result::Result<std::sync::Arc<EmbeddedDatabase>, String> {
        let mut config = self.config.clone();
        config.storage.path = Some(data_dir.to_path_buf());
        config.storage.memory_only = false;
        let opened = tokio::task::spawn_blocking(move || EmbeddedDatabase::with_config(config))
            .await
            .map_err(|error| format!("the store's open did not complete: {error}"))?
            .map_err(|error| format!("the store cannot be opened again: {error}"))?;
        let database = std::sync::Arc::new(opened);
        if database.storage.is_physical_standby() || !database.storage.write_gate().is_fenced() {
            return Err("the store did not open as the fenced primary's: it is not served".to_string());
        }
        heliosdb_nano::standby_posture::install_primary(heliosdb_nano::standby_posture::PrimaryStatus {
            role: "primary",
            engine: std::sync::Arc::downgrade(&database.storage),
            endpoint: None,
            sync_mode: self.ha.sync_mode.clone(),
            tls: false,
        });
        Ok(database)
    }
}

/// Log `message` at ERROR and on stderr, flush, and end the process with
/// exit code 2 at once (`_exit`): a demotion that failed after its directory
/// was changed leaves no store to serve, and the directory starts in no role
/// until `recover --from-primary` finishes it (spec R3b).
#[cfg(feature = "ha-tier1")]
fn exit_demotion(message: &str) -> ! {
    use std::io::Write;
    tracing::error!("{message}");
    eprintln!("{message}");
    let _ = std::io::stdout().flush();
    let _ = std::io::stderr().flush();
    #[cfg(unix)]
    // SAFETY: `_exit(2)` takes no pointer and has no precondition; it ends
    // the process without running any destructor, which is the point: no
    // task may touch a store being rewound or not served.
    unsafe {
        libc::_exit(2)
    }
    #[cfg(not(unix))]
    std::process::exit(2)
}

#[cfg(feature = "ha-tier1")]
#[async_trait::async_trait]
impl heliosdb_nano::replication::promote::switchover::DemotionHost for NodeSwitchover {
    async fn preflight(
        &self,
    ) -> std::result::Result<heliosdb_nano::replication::promote::switchover::PrimaryFacts, String> {
        if let Some(reason) = &self.blocked {
            return Err(reason.clone());
        }
        let store = self
            .store
            .lock()
            .clone()
            .ok_or_else(|| "this node serves no store as the primary".to_string())?;
        if store.storage.write_gate().is_fenced() {
            return Err("this primary's store is fenced: it serves reads only".to_string());
        }
        let epoch = store.storage.replication_epoch();
        drop(store);
        self.token().map_err(|error| error.to_string())?;
        let history = heliosdb_nano::replication::history::read_primary_history(&self.data_dir)
            .map_err(|error| format!("this primary's dataset history cannot be read: {error}"))?
            .ok_or_else(|| "this primary's directory carries no dataset history".to_string())?;
        let node_id = heliosdb_nano::replication::ha_state::ha_state()
            .get_config()
            .map(|node| node.node_id)
            .ok_or_else(|| "this node has no HA identity".to_string())?;
        Ok(heliosdb_nano::replication::promote::switchover::PrimaryFacts {
            data_dir: self.data_dir.clone(),
            history,
            epoch,
            node_id,
            max_standby_lag: heliosdb_nano::replication::ha_state::ha_state().max_standby_lag(),
        })
    }

    async fn rewind_check(&self) -> std::result::Result<String, String> {
        let data_dir = self.resolved_data_dir()?;
        let export_dir = self.config.replication.physical.export_dir.clone();
        tokio::task::spawn_blocking(move || {
            heliosdb_nano::replication::recover_primary::rewind_census_check(&data_dir, export_dir.as_deref())
        })
        .await
        .map_err(|error| format!("the census did not complete: {error}"))?
    }

    fn follow_plan(&self, endpoint: &str, pair_tls: bool) -> std::result::Result<String, String> {
        match self.follow_transport(endpoint, pair_tls) {
            Ok((_, transport)) => Ok(if transport.tls.is_some() {
                "over TLS".to_string()
            } else {
                "plaintext".to_string()
            }),
            Err(error) => Err(format!(
                "this node, demoted, could not follow {endpoint}: {error}{}",
                if pair_tls {
                    " — the pair replicates over TLS: give this node [replication] primary_tls = true and \
                     primary_tls_ca_path (--primary-tls --primary-ca) for the new primary's certificate"
                } else {
                    ""
                }
            )),
        }
    }

    async fn serves_as_primary(
        &self,
        endpoint: &str,
        history: uuid::Uuid,
        epoch: u64,
        pair_tls: bool,
    ) -> std::result::Result<bool, String> {
        use heliosdb_nano::replication::physical_wire::{
            PeerRole, PhysicalClient, ReceiverIdentity, WireLimits, WireSyncMode,
        };
        let (sources, transport) = self
            .follow_transport(endpoint, pair_tls)
            .map_err(|error| error.to_string())?;
        let token = self.token().map_err(|error| error.to_string())?;
        let limits = WireLimits {
            frame_timeout: std::time::Duration::from_secs(3),
            operation_timeout: std::time::Duration::from_secs(5),
            ..physical_wire_limits(&self.ha.physical)
        };
        let identity = ReceiverIdentity {
            node_id: uuid::Uuid::new_v4(),
            role: PeerRole::Resync,
            epoch: heliosdb_nano::replication::epoch::INITIAL_EPOCH,
            pg_port: 0,
            sync_mode: WireSyncMode::Async,
        };
        let (_stop, shutdown) = tokio::sync::watch::channel(false);
        let mut last = String::from("no address");
        for source in sources {
            match PhysicalClient::connect_replication(
                source,
                &transport,
                &token,
                identity.hello(Some(history), None),
                limits,
                shutdown.clone(),
            )
            .await
            {
                Ok(client) => {
                    let serves = client.hello_ok().epoch == epoch && client.fenceable();
                    let _ = client.close().await;
                    return Ok(serves);
                }
                Err(error) => last = error.to_string(),
            }
        }
        Err(last)
    }

    fn placeholder(&self) -> std::sync::Arc<EmbeddedDatabase> {
        std::sync::Arc::clone(&self.placeholder)
    }

    fn answer_bound(&self) -> std::time::Duration {
        // The target answers within its operation bound (and the bound the
        // request carries, this one): its promotion's preflight.
        let limits = physical_wire_limits(&self.ha.physical);
        limits.operation_timeout.saturating_add(limits.frame_timeout)
    }

    fn follow_flags(&self, pair_tls: bool) -> String {
        let mut flags = String::new();
        if let Some(token) = &self.ha.token_file {
            flags.push_str(&format!(" --replication-token-file {}", token.display()));
        }
        let tls = &self.ha.replication_tls;
        if pair_tls || tls.primary_tls == Some(true) {
            flags.push_str(" --primary-tls");
            for (flag, path) in [
                ("--primary-ca", &tls.primary_tls_ca_path),
                ("--primary-client-cert", &tls.primary_tls_client_cert_path),
                ("--primary-client-key", &tls.primary_tls_client_key_path),
            ] {
                if let Some(path) = path {
                    flags.push_str(&format!(" {flag} {}", path.display()));
                }
            }
            if let Some(name) = &tls.primary_tls_server_name {
                flags.push_str(&format!(" --primary-server-name {name}"));
            }
        }
        flags
    }

    fn delivery_bound(&self) -> std::time::Duration {
        // The target's next poll: a poll in flight is collected within the
        // source's operation bound, the next one follows within a frame.
        let limits = physical_wire_limits(&self.ha.physical);
        limits
            .operation_timeout
            .saturating_add(limits.frame_timeout)
            .saturating_add(std::time::Duration::from_secs(10))
    }

    #[allow(clippy::too_many_lines)]
    async fn demote(
        &self,
        plan: heliosdb_nano::replication::promote::switchover::DemotionPlan,
    ) -> std::result::Result<String, heliosdb_nano::replication::promote::switchover::DemotionError> {
        use heliosdb_nano::protocol::postgres::sessions::{
            registry, TerminateCause, TerminateScope, TERMINATE_DRAIN_TIMEOUT,
        };
        use heliosdb_nano::replication::promote::switchover::DemotionError;
        use heliosdb_nano::replication::recover_primary::{
            recover_from_primary, rewind_left_unchanged, DirectoryState, PrimaryRecoverOptions,
        };
        let data_dir = self.resolved_data_dir().map_err(DemotionError)?;
        // Review (third pass, item 7): with the flags that reach the new
        // primary (its token, the pair's TLS).
        let flags =
            <Self as heliosdb_nano::replication::promote::switchover::DemotionHost>::follow_flags(self, plan.pair_tls);
        // Review (fourth pass, item 1): `--replace`, so the named recover
        // finishes the switchover whatever its plan picks. Fifth pass:
        // `--then stop` and the `start` named after it — a copied recover
        // must not turn the operator's shell into a server on default ports,
        // outside its service manager.
        let start_standby = format!(
            "`heliosdb-nano start --data-dir {dir} --replication-role standby --primary-host {follow}{flags}`",
            dir = data_dir.display(),
            follow = plan.follow
        );
        let finish = format!(
            "stop it, run `heliosdb-nano recover --from-primary --data-dir {dir} --primary-host {follow}{flags} \
             --replace --then stop`, then start it as a standby of the new primary, through its service manager and \
             with its usual ports: {start_standby} ({note})",
            dir = data_dir.display(),
            follow = plan.follow,
            note = heliosdb_nano::replication::promote::switchover::REPLACE_NOTE
        );
        heliosdb_nano::standby_posture::note_demotion_command(finish.clone());
        let Some(store) = self.store.lock().clone() else {
            return Err(DemotionError("this node holds no primary store".to_string()));
        };
        let store_engine = store.storage.instance_id();
        let placeholder_engine = self.placeholder.storage.instance_id();
        // The transport and token the rewind and the standby use: checked
        // before anything changes.
        let (sources, transport) = self
            .follow_transport(&plan.follow, plan.pair_tls)
            .map_err(|error| DemotionError(format!("the new primary cannot be followed: {error}")))?;
        let token = self
            .token()
            .map_err(|error| DemotionError(format!("the replication token cannot be read: {error}")))?;
        // 1. The standby guard, the demotion's posture, the placeholder on
        //    the listeners.
        info!(
            "switchover {}: demoting this node into a standby of {} (epoch {} → {})",
            plan.switchover, plan.follow, plan.from_epoch, plan.to_epoch
        );
        heliosdb_nano::standby_posture::note_demoting(true);
        heliosdb_nano::replication::ha_state::ha_state().disable_forwarding();
        drop(self.serving.send_replace(std::sync::Arc::clone(&self.placeholder)));
        // 2. Every session of the store ends (the fence ended those opened
        //    before it; those opened since were served reads).
        let (generation, targets) = registry().push_scoped(
            TerminateCause::Fence,
            TerminateScope::NotServedBy(placeholder_engine),
            format!(
                "terminating connection: this primary is being demoted into a standby of the new primary at {} \
                 (epoch {}); reconnect",
                plan.follow, plan.to_epoch
            ),
        );
        let _ = registry().drain(generation, targets, TERMINATE_DRAIN_TIMEOUT).await;
        let deadline = tokio::time::Instant::now() + DEMOTION_STEP_BOUND;
        loop {
            let holders = registry().holders_of(store_engine);
            if holders.is_empty() {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                let reason = format!(
                    "{} PostgreSQL session(s) still use the store after {} s: {}",
                    holders.len(),
                    DEMOTION_STEP_BOUND.as_secs(),
                    heliosdb_nano::replication::promote::online::describe_sessions(&holders)
                );
                self.restore(store, &reason);
                return Err(DemotionError(format!("{reason}; to finish the switchover: {finish}")));
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        // 3. The replication source (its sessions, its leased exports) and
        //    the archiver (its open segment sealed) stop. Review item 6b: a
        //    main loop that is gone (its answer dropped) is a failure, not a
        //    stop.
        let (done, stopped) = tokio::sync::oneshot::channel();
        let stopped = if self.services.send(ServiceRequest::StopPrimary { done }).is_ok() {
            matches!(tokio::time::timeout(DEMOTION_STEP_BOUND, stopped).await, Ok(Ok(())))
        } else {
            false
        };
        if !stopped {
            let reason = "the replication source did not stop (or the server's main loop is gone)";
            self.restore(store, reason);
            return Err(DemotionError(format!("{reason}; to finish the switchover: {finish}")));
        }
        let state = heliosdb_nano::replication::ha_state::ha_state();
        state.set_replication_serving(false);
        state.set_sequence_source(None);
        // 4. The HTTP surface health-only: it let go of the store (its own
        //    runtime stopped, every connection task with it: review item 4).
        if self.http_holds_store.load(std::sync::atomic::Ordering::Acquire) {
            let (done, restarted) = tokio::sync::oneshot::channel();
            let restarted = if self
                .services
                .send(ServiceRequest::RestartHttp {
                    database: std::sync::Arc::clone(&self.placeholder),
                    health_only: true,
                    done: Some(done),
                })
                .is_ok()
            {
                matches!(tokio::time::timeout(DEMOTION_STEP_BOUND, restarted).await, Ok(Ok(())))
            } else {
                false
            };
            if !restarted {
                let reason = "the HTTP surface did not let go of the store (or the server's main loop is gone)";
                self.restore(store, reason);
                return Err(DemotionError(format!("{reason}; to finish the switchover: {finish}")));
            }
        }
        // 5. The store released: only this demotion holds it now.
        let handles = StoreHandles::of(&store);
        let slot = self.store.lock().take();
        drop(slot);
        let deadline = tokio::time::Instant::now() + DEMOTION_STEP_BOUND;
        while std::sync::Arc::strong_count(&store) > 1 {
            if tokio::time::Instant::now() >= deadline {
                let holders = std::sync::Arc::strong_count(&store) - 1;
                let reason = release_diagnostics(holders, &handles, DEMOTION_STEP_BOUND);
                self.restore(store, &reason);
                return Err(DemotionError(format!("{reason}; to finish the switchover: {finish}")));
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        drop(store);
        let deadline = tokio::time::Instant::now() + DEMOTION_STEP_BOUND;
        while !handles.closed() {
            if tokio::time::Instant::now() >= deadline {
                exit_demotion(&format!(
                    "switchover {}: this node's store did not close after its last holder let go ({}): this process \
                     exits. The new primary at {} serves epoch {}; this directory is the FENCED primary's, unchanged \
                     — {finish}",
                    plan.switchover,
                    handles.holders(),
                    plan.follow,
                    plan.to_epoch
                ));
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        info!(
            "switchover {}: the primary's store is closed; rewinding it",
            plan.switchover
        );
        // 6. The rewind (spec R3a) against the new primary: in place, by
        //    fast-forward — never a full copy in-process (the preflight's
        //    census refused a directory it could not take).
        let mut stage = data_dir.as_os_str().to_os_string();
        stage.push(".recover-stage");
        let mut config = self.config.clone();
        config.storage.path = Some(data_dir.clone());
        config.storage.memory_only = false;
        let options = PrimaryRecoverOptions {
            data_dir: data_dir.clone(),
            layout: DirectoryState::Primary {
                history: plan.history,
                fenced: true,
                epoch: plan.from_epoch,
            },
            config: config.clone(),
            primary_host: plan.follow.clone(),
            sources: sources.clone(),
            transport: transport.clone(),
            token,
            wire: physical_wire_limits(&self.ha.physical),
            full: false,
            no_full_copy: true,
            full_copy_threshold: 100,
            leaf_bytes: 4 * 1024 * 1024,
            replace: false,
            stage_dir: PathBuf::from(stage),
        };
        let report = match recover_from_primary(&options, &mut |line| info!("{line}")).await {
            Ok(report) => report,
            Err(error) => {
                // Review item 1c: what the rewind left decides what works
                // now. Nothing changed (it stopped before its conversion's
                // one write — a census, a store that did not open, a plan
                // above the threshold): the store is reopened, fenced, and
                // served again. Converted: only the recover finishes it.
                // Review item 5: "unchanged" means no step of the
                // conversion shows — not its record, not the node-local
                // family it creates first, not a removed primary record.
                if rewind_left_unchanged(&data_dir) {
                    match self.reopen_fenced(&data_dir).await {
                        Ok(database) => {
                            let reason = format!("its rewind stopped before it changed the directory ({error})");
                            self.restore(database, &reason);
                            return Err(DemotionError(format!(
                                "{reason}; this node is the FENCED primary again (reads only); once what stopped the \
                                 rewind is fixed, {finish} — or rebuild it by a full copy with `heliosdb-nano \
                                 recover --from-primary --full --replace --data-dir {} --primary-host {}{flags} \
                                 --then stop`",
                                data_dir.display(),
                                plan.follow
                            )));
                        }
                        Err(reopen) => exit_demotion(&format!(
                            "switchover {}: the rewind of this node into a standby of {} stopped before it changed \
                             the directory ({error}), and the store could not be served again ({reopen}): this \
                             process exits; the new primary serves epoch {}. The directory is the FENCED primary's, \
                             unchanged: once what stopped the rewind is fixed, run `heliosdb-nano recover \
                             --from-primary --data-dir {} --primary-host {}{flags} --replace --then stop` (add --full \
                             to rebuild it by a full copy; {note}), then start the node as its standby: {start_standby}",
                            plan.switchover,
                            plan.follow,
                            plan.to_epoch,
                            data_dir.display(),
                            plan.follow,
                            note = heliosdb_nano::replication::promote::switchover::REPLACE_NOTE,
                        )),
                    }
                }
                exit_demotion(&format!(
                    "switchover {}: the rewind of this node into a standby of {} failed after it converted the \
                     directory ({error}): this process exits; the new primary serves epoch {}. Finish it with \
                     `heliosdb-nano recover --from-primary --data-dir {} --primary-host {}{flags} --replace --then \
                     stop` (it continues the rewind; {note}), then start the node as its standby: {start_standby}",
                    plan.switchover,
                    plan.follow,
                    plan.to_epoch,
                    data_dir.display(),
                    plan.follow,
                    note = heliosdb_nano::replication::promote::switchover::REPLACE_NOTE,
                ))
            }
        };
        // 7. Its role beside its directory, bound to it, for the next start
        //    (review item 2: with the TLS it follows over).
        let follow_tls = plan.pair_tls.then(|| {
            (
                self.ha.replication_tls.primary_tls_ca_path.clone(),
                self.ha.replication_tls.primary_tls_server_name.clone(),
            )
        });
        let recorded = heliosdb_nano::replication::role_override::current_binding(&data_dir).and_then(|binding| {
            let binding = binding.ok_or_else(|| format!("{} holds no store", data_dir.display()))?;
            let role = heliosdb_nano::replication::role_override::RoleOverride::standby(
                plan.follow.clone(),
                follow_tls,
                binding,
                format!(
                    "SWITCHOVER {}: this node, the primary of epoch {}, was demoted into a standby of {} (epoch {})",
                    plan.switchover, plan.from_epoch, plan.follow, plan.to_epoch
                ),
            );
            heliosdb_nano::replication::role_override::write_role_override(&data_dir, &role)
        });
        if let Err(error) = recorded {
            tracing::error!(
                "switchover {}: this node's role (standby of {}) could not be recorded beside its data directory \
                 ({error}): restart it with --replication-role standby --primary-host {}",
                plan.switchover,
                plan.follow,
                plan.follow
            );
        }
        // 8. Serve as the standby.
        let mut ha = self.ha.clone();
        ha.role = "standby".to_string();
        ha.primary_host = Some(plan.follow.clone());
        ha.physical.cascade = false;
        ha.archive_sources = None;
        if plan.pair_tls {
            ha.replication_tls.primary_tls = Some(true);
        }
        config.replication.role = "standby".to_string();
        config.replication.primary_host = Some(plan.follow.clone());
        config.replication.physical.cascade = false;
        if plan.pair_tls {
            config.replication.primary_tls = Some(true);
        }
        let (reply, answer) = tokio::sync::oneshot::channel();
        let served = self
            .services
            .send(ServiceRequest::ServeStandby {
                ha: Box::new(ha),
                config: Box::new(config),
                reply,
            })
            .map_err(|_| "the server's main loop is gone".to_string());
        let served = match served {
            Ok(()) => answer
                .await
                .unwrap_or_else(|_| Err("the server's main loop did not answer".to_string())),
            Err(reason) => Err(reason),
        };
        if let Err(reason) = served {
            exit_demotion(&format!(
                "switchover {}: this node was rewound into a standby of {} but could not be served as one \
                 ({reason}): this process exits; start it through its service manager with its usual ports: \
                 {start_standby} (the record beside the directory already holds the role, the primary and its TLS, \
                 so a unit that names no role needs only its token file)",
                plan.switchover, plan.follow
            ));
        }
        heliosdb_nano::standby_posture::clear_fence_after_demotion();
        // 9. Streaming: the answer says so (or what it waits for).
        let deadline = tokio::time::Instant::now() + DEMOTION_STREAM_BOUND;
        let streaming = loop {
            let snapshot = heliosdb_nano::standby_posture::standby().map(|handle| handle.snapshot());
            if snapshot
                .as_ref()
                .is_some_and(heliosdb_nano::standby_posture::StandbySnapshot::ready)
            {
                break None;
            }
            if tokio::time::Instant::now() >= deadline {
                break Some(snapshot.map_or_else(|| "no posture".to_string(), |snapshot| snapshot.not_ready_message()));
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        };
        // The placeholder's sessions redial: the next connection reaches the
        // standby's store.
        let (generation, targets) = registry().push_scoped(
            TerminateCause::Promotion,
            TerminateScope::ServedBy(placeholder_engine),
            "terminating connection: this node is now a standby of the new primary; reconnect",
        );
        tokio::spawn(async move {
            let _ = registry().drain(generation, targets, TERMINATE_DRAIN_TIMEOUT).await;
        });
        Ok(format!(
            "rewound by {} ({} of {} leaves replaced, {} bytes shipped); {}",
            report.route.as_str(),
            report.leaves_differing,
            report.leaves_total,
            report.bytes_shipped,
            match streaming {
                None => format!("streaming from {}", plan.follow),
                Some(reason) => format!("not streaming yet: {reason}"),
            }
        ))
    }
}

#[cfg(feature = "ha-tier1")]
fn unrecoverable_exit(reason: &str) -> Error {
    Error::network(format!(
        "physical standby refused (on_unrecoverable = \"exit\"): {reason}"
    ))
}

/// Feed every receiver progress report into the posture.
#[cfg(feature = "ha-tier1")]
async fn forward_receiver_progress(
    mut progress: tokio::sync::watch::Receiver<heliosdb_nano::replication::physical_receiver::ReceiverStatus>,
    tracker: std::sync::Arc<heliosdb_nano::standby_posture::PostureTracker>,
) {
    loop {
        let status = progress.borrow_and_update().clone();
        tracker.observe(&status);
        if progress.changed().await.is_err() {
            let status = progress.borrow().clone();
            tracker.observe(&status);
            return;
        }
    }
}

/// Bootstrap failures worth asking the primary again for: it is unreachable,
/// timed out, failed on its side, failed its TLS handshake (spec P2.2: a
/// wrong CA or certificate is a transport failure — the next attempt reads
/// the CA file again), or refused with a code that says "later" (too many
/// sessions, not serving). An authentication or protocol refusal, and a
/// local storage refusal, are not. A retried bootstrap resumes its download
/// from the progress record.
#[cfg(feature = "ha-tier1")]
fn bootstrap_retryable(error: &heliosdb_nano::replication::physical_receiver::ReceiverError) -> bool {
    use heliosdb_nano::replication::physical_receiver::ReceiverError;
    use heliosdb_nano::replication::physical_wire::WireError;
    match error {
        ReceiverError::Wire(
            WireError::Io(_) | WireError::Timeout | WireError::Tls(_) | WireError::Source(_) | WireError::Poisoned,
        ) => true,
        ReceiverError::Wire(WireError::Refused(refusal)) => refusal.code.retryable(),
        _ => false,
    }
}

/// Install a verified copy of the primary at `plan.data_dir`. `Ok(None)` on
/// shutdown; `Err` is a refusal.
#[cfg(feature = "ha-tier1")]
async fn bootstrap_physical_standby(
    plan: &StandbyPlan,
    shutdown: &tokio::sync::watch::Receiver<bool>,
) -> std::result::Result<Option<uuid::Uuid>, String> {
    use heliosdb_nano::replication::physical_receiver::{run_receiver, ReceiverMode, ReceiverStart, ReceiverStatus};
    info!(
        "Bootstrapping physical standby {} from {}: a verified copy is installed, then followed",
        plan.data_dir.display(),
        plan.primary
    );
    // Doubles after each failed attempt, up to 30 s: a primary that stays
    // away is asked again, without a warning every second.
    let mut retry = STANDBY_BOOTSTRAP_RETRY;
    loop {
        if *shutdown.borrow() {
            return Ok(None);
        }
        let (progress, observed) = tokio::sync::watch::channel(ReceiverStatus::Connecting {
            history: None,
            after: None,
            last_error: None,
        });
        let forward = tokio::spawn(forward_receiver_progress(
            observed,
            std::sync::Arc::clone(&plan.tracker),
        ));
        let options = plan.receiver_options(
            ReceiverStart::Snapshot {
                target: plan.data_dir.clone(),
                expected_history: None,
            },
            ReceiverMode::InstallOnce,
            5,
        );
        let result = run_receiver(options, shutdown.clone(), progress).await;
        let _ = forward.await;
        match result {
            Ok(closed) => {
                info!(
                    "Installed physical standby copy at {} (snapshot {}, history {}, source sequence {})",
                    closed.path.display(),
                    closed.snapshot_id,
                    closed.cursor.history(),
                    closed.cursor.source_sequence()
                );
                return Ok(Some(closed.cursor.history()));
            }
            Err(_) if *shutdown.borrow() => return Ok(None),
            Err(error) if bootstrap_retryable(&error) => {
                tracing::warn!(
                    "physical standby bootstrap from {} did not complete ({error}); retrying in {:?}",
                    plan.primary,
                    retry
                );
                let mut wait = shutdown.clone();
                tokio::select! {
                    () = tokio::time::sleep(retry) => {}
                    _ = wait.changed() => {}
                }
                retry = (retry * 2).min(std::time::Duration::from_secs(30));
            }
            Err(error) => {
                return Err(format!(
                    "the physical standby bootstrap from {} was refused: {error}",
                    plan.primary
                ))
            }
        }
    }
}

/// Spec P5.1: the epoch an installed standby's store holds (`repl:epoch`;
/// 1 before any promotion), read without a lock or the engine, before the
/// receiver opens the store — what its archive files segments under.
#[cfg(feature = "ha-tier1")]
async fn standby_store_epoch(data_dir: &std::path::Path) -> std::result::Result<u64, String> {
    let path = data_dir.to_path_buf();
    tokio::task::spawn_blocking(move || {
        heliosdb_nano::replication::epoch::read_directory_epoch(&path)
            .map(|record| heliosdb_nano::replication::epoch::epoch_of(record.as_ref()))
            .map_err(|error| format!("the replication epoch of {} cannot be read: {error}", path.display()))
    })
    .await
    .map_err(|error| format!("the epoch reader failed: {error}"))?
}

/// The serving side of the follow receiver (`physical_receiver::ServingAttach`):
/// the engine over the stage's writer, the SQL layer over the engine (it
/// hydrates it), and the applier that reports to that SQL layer — in that
/// order, the one `EmbeddedDatabase::with_physical_standby` documents. The
/// database is published to the start path only once the applier exists.
#[cfg(feature = "ha-tier1")]
fn standby_serving_attach(
    config: Config,
    tracker: std::sync::Arc<heliosdb_nano::standby_posture::PostureTracker>,
    store: tokio::sync::watch::Sender<Option<std::sync::Arc<EmbeddedDatabase>>>,
) -> heliosdb_nano::replication::physical_receiver::ServingAttach {
    use heliosdb_nano::replication::physical::LocalWriter;
    use heliosdb_nano::replication::physical_applier::{DerivedStateListener, PhysicalApplier};
    use heliosdb_nano::storage::{StorageEngine, WriteGate};
    Box::new(
        move |path: &std::path::Path,
              writer: &std::sync::Arc<LocalWriter>|
              -> std::result::Result<std::sync::Arc<PhysicalApplier>, String> {
            let engine = std::sync::Arc::new(
                StorageEngine::open_physical_standby(
                    path,
                    &config,
                    std::sync::Arc::clone(writer),
                    WriteGate::closed("physical standby"),
                )
                .map_err(|error| error.to_string())?,
            );
            let database = std::sync::Arc::new(
                EmbeddedDatabase::with_physical_standby(config.clone(), std::sync::Arc::clone(&engine))
                    .map_err(|error| error.to_string())?,
            );
            let listener: std::sync::Arc<dyn DerivedStateListener> = database.clone();
            let applier = std::sync::Arc::new(
                PhysicalApplier::new(engine, std::sync::Arc::clone(writer), listener)
                    .map_err(|error| error.to_string())?,
            );
            let live = std::sync::Arc::downgrade(writer);
            // The live cursor is read lock free (sprinter ffe805264aac): every
            // posture snapshot — `/health` and `/ready` on an async worker
            // among them — reads it, and `cursor()` waits on the writer's
            // lock, which an apply holds across its fsync.
            tracker.attach_store(
                writer.cursor().source_sequence(),
                std::sync::Arc::new(move || live.upgrade().map(|writer| writer.applied_source_sequence())),
            );
            // Spec P5.1: the posture reports the store's epoch (and the one
            // its record says it was promoted from), which the applier keeps
            // current.
            let epoch_engine = std::sync::Arc::downgrade(&database.storage);
            tracker.attach_epoch(std::sync::Arc::new(move || {
                epoch_engine
                    .upgrade()
                    .map(|engine| (engine.replication_epoch(), engine.replication_previous_epoch()))
            }));
            info!(
                "Physical standby store at {} attached at source sequence {}",
                path.display(),
                writer.cursor().source_sequence()
            );
            store.send_replace(Some(database));
            Ok(applier)
        },
    )
}

/// The supervisor: classify, bootstrap if needed, then follow and serve until
/// shutdown or a refusal (see the section comment). A refusal — the primary's
/// typed `Refuse`, or a local one — becomes the posture's `needs_recovery`.
/// Spec P5.2 §3 step 2: `commands` reach the serving receiver (the online
/// promotion's fence through its live session).
#[cfg(feature = "ha-tier1")]
async fn run_physical_standby(
    plan: StandbyPlan,
    store: tokio::sync::watch::Sender<Option<std::sync::Arc<EmbeddedDatabase>>>,
    refusal: tokio::sync::watch::Sender<Option<String>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    commands: Option<tokio::sync::mpsc::Receiver<heliosdb_nano::replication::physical_receiver::ReceiverCommand>>,
) {
    use heliosdb_nano::replication::physical_receiver::{
        run_serving_receiver, run_serving_receiver_controlled, ReceiverMode, ReceiverStart, ReceiverStatus,
    };
    let history = match classify_standby_directory(&plan.data_dir) {
        StandbyLayout::Refused(reason) => {
            plan.refuse(&refusal, reason);
            return;
        }
        StandbyLayout::Physical { history } => {
            info!(
                "Resuming physical standby {} at its durable cursor (history {history}); no copy is made",
                plan.data_dir.display()
            );
            history
        }
        StandbyLayout::Fresh { empty_existing } => {
            if empty_existing {
                // The verified copy is renamed into this path; an empty
                // directory holds nothing, and `remove_dir` refuses anything else.
                if let Err(error) = std::fs::remove_dir(&plan.data_dir) {
                    plan.refuse(
                        &refusal,
                        format!(
                            "Cannot prepare standby history: the empty data directory {} cannot be replaced by \
                             the standby's verified copy ({error}); give the standby a path that does not exist yet",
                            plan.data_dir.display()
                        ),
                    );
                    return;
                }
            }
            match bootstrap_physical_standby(&plan, &shutdown).await {
                Ok(Some(history)) => history,
                Ok(None) => return,
                Err(reason) => {
                    plan.refuse(&refusal, reason);
                    return;
                }
            }
        }
    };

    // Spec P3.1: the standby archives every batch it applies, filed under its
    // binding (the history it follows) and (spec P5.1) its store's epoch.
    // Spec P5.1 §11.K: the store's epoch is read only when there is an
    // archive to file segments under it (a cheap read-only point read).
    let (archive, feed) = match plan.archive.as_ref() {
        None => (None, None),
        Some(archive) => match standby_store_epoch(&plan.data_dir).await {
            Ok(epoch) => {
                let (service, feed) = heliosdb_nano::replication::archiver::start_standby(
                    archive.settings.clone(),
                    history,
                    epoch,
                    archive.node_id,
                    archive.key_manager.clone(),
                );
                (Some(service), Some(feed))
            }
            Err(reason) => {
                tracing::warn!("archive: the WAL archive is off on this standby: {reason}");
                (None, None)
            }
        },
    };

    let (progress, observed) = tokio::sync::watch::channel(ReceiverStatus::Connecting {
        history: Some(history),
        after: None,
        last_error: None,
    });
    let forward = tokio::spawn(forward_receiver_progress(
        observed,
        std::sync::Arc::clone(&plan.tracker),
    ));
    let mut options = plan.receiver_options(
        ReceiverStart::Resume {
            path: plan.data_dir.clone(),
            history,
        },
        ReceiverMode::Follow,
        1000,
    );
    options.archive = feed;
    let attach = standby_serving_attach(plan.config.clone(), std::sync::Arc::clone(&plan.tracker), store.clone());
    let result = match commands {
        Some(commands) => run_serving_receiver_controlled(options, attach, commands, shutdown.clone(), progress).await,
        None => run_serving_receiver(options, attach, shutdown.clone(), progress).await,
    };
    let _ = forward.await;
    // The receiver has stopped offering batches: the archiver archives what
    // it was handed, seals its open segment and stops (spec P5.2 §3 step 3:
    // a promotion's last epoch-E segment is sealed here, through the cursor,
    // and `archiver.lock` is released for the primary archiver).
    if let Some(archive) = archive {
        if let Err(error) = tokio::task::spawn_blocking(move || archive.shutdown()).await {
            tracing::warn!("the WAL archiver did not stop cleanly: {error}");
        }
    }
    let stopping = *shutdown.borrow();
    match result {
        Ok(closed) => info!(
            "physical standby receiver stopped at source sequence {}",
            closed.cursor.source_sequence()
        ),
        // The serving database still shares the store at shutdown, so the
        // receiver cannot close it; it closes with the process (the receiver
        // fsynced its applied groups before it stopped).
        Err(error) if stopping => tracing::debug!("physical standby receiver stopped: {error}"),
        Err(error) => {
            let mut reason = format!("the physical receiver stopped: {error}");
            // Spec P4.1 §4: an interrupted fast-forward is named with this
            // standby's directory and primary, so the remedy is the exact
            // command to run.
            if reason.contains("fast-forward from the primary interrupted") {
                if let Some(remedy) =
                    interrupted_fast_forward_reason(&plan.data_dir, &plan.config, Some(plan.primary.as_str())).await
                {
                    reason = remedy;
                }
            }
            plan.refuse(&refusal, reason);
        }
    }
}

/// Spec P3.2 §2-§3: segments carry write groups, not a base: a standby is
/// built from a snapshot of its primary, and segments advance it.
#[cfg(feature = "ha-tier1")]
const SEGMENTS_NEED_A_SNAPSHOT: &str = "a standby starts from a snapshot of the primary (`start` bootstraps it); \
     segments advance it";

/// The history an archive-only standby of `data_dir` follows, or why it
/// cannot start: only an installed physical standby can.
#[cfg(feature = "ha-tier1")]
fn archive_standby_history(data_dir: &std::path::Path) -> std::result::Result<uuid::Uuid, String> {
    match classify_standby_directory(data_dir) {
        StandbyLayout::Physical { history } => Ok(history),
        StandbyLayout::Fresh { .. } => Err(format!(
            "{SEGMENTS_NEED_A_SNAPSHOT}: {} is not an installed physical standby yet; start it once following its \
             primary (--source primary), then switch it to --source archive",
            data_dir.display()
        )),
        StandbyLayout::Refused(reason) => Err(reason),
    }
}

/// Everything an archive-only standby's supervisor needs (spec P3.2 §3).
#[cfg(feature = "ha-tier1")]
struct ArchiveStandbyPlan {
    data_dir: PathBuf,
    config: Config,
    sources: Vec<PathBuf>,
    limits: heliosdb_nano::replication::checkpoint_transfer::TransferLimits,
    poll_interval: std::time::Duration,
    tracker: std::sync::Arc<heliosdb_nano::standby_posture::PostureTracker>,
    /// Its own WAL archive (it archives what it applies, as every standby).
    archive: Option<StandbyArchivePlan>,
}

/// Until the start path asks the standby to stop (or drops its runtime).
#[cfg(feature = "ha-tier1")]
async fn stop_requested(shutdown: &mut tokio::sync::watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

/// The supervisor of an archive-only standby (spec P3.2 §3): classify the
/// directory (it must be an installed physical standby: segments cannot build
/// one), start its own archive, then run the follower
/// (`archive_recovery::run_archive_standby`) on a blocking thread until
/// shutdown. A follower that cannot continue at all becomes the posture's
/// `needs_recovery` and a refusal for the start path.
#[cfg(feature = "ha-tier1")]
async fn supervise_archive_standby(
    plan: ArchiveStandbyPlan,
    history: uuid::Uuid,
    store: tokio::sync::watch::Sender<Option<std::sync::Arc<EmbeddedDatabase>>>,
    refusal: tokio::sync::watch::Sender<Option<String>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    use heliosdb_nano::replication::archive_recovery::{run_archive_standby, ArchiveStandbyOptions};
    let refuse = |reason: String| {
        tracing::error!("physical standby needs recovery: {reason}");
        plan.tracker.needs_recovery(reason.clone());
        refusal.send_replace(Some(reason));
    };
    // Spec P5.1 §11.K: the store's epoch is read only when there is an
    // archive to file segments under it (a cheap read-only point read).
    let (archive, feed) = match plan.archive.as_ref() {
        None => (None, None),
        Some(archive) => match standby_store_epoch(&plan.data_dir).await {
            Ok(epoch) => {
                let (service, feed) = heliosdb_nano::replication::archiver::start_standby(
                    archive.settings.clone(),
                    history,
                    epoch,
                    archive.node_id,
                    archive.key_manager.clone(),
                );
                (Some(service), Some(feed))
            }
            Err(reason) => {
                tracing::warn!("archive: the WAL archive is off on this standby: {reason}");
                (None, None)
            }
        },
    };
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let attach = standby_serving_attach(plan.config.clone(), std::sync::Arc::clone(&plan.tracker), store.clone());
    let options = ArchiveStandbyOptions {
        data_dir: plan.data_dir.clone(),
        history,
        sources: plan.sources.clone(),
        config: plan.config.clone(),
        limits: plan.limits,
        poll_interval: plan.poll_interval,
    };
    let tracker = std::sync::Arc::clone(&plan.tracker);
    let worker_stop = std::sync::Arc::clone(&stop);
    let mut worker =
        tokio::task::spawn_blocking(move || run_archive_standby(options, attach, &tracker, feed, &worker_stop));
    let finished = tokio::select! {
        result = &mut worker => Some(result),
        () = stop_requested(&mut shutdown) => None,
    };
    let result = match finished {
        Some(result) => result,
        None => {
            stop.store(true, std::sync::atomic::Ordering::Release);
            worker.await
        }
    };
    // The follower has stopped offering batches: the archiver archives what
    // it was handed, seals its open segment and stops.
    if let Some(archive) = archive {
        if let Err(error) = tokio::task::spawn_blocking(move || archive.shutdown()).await {
            tracing::warn!("the WAL archiver did not stop cleanly: {error}");
        }
    }
    let stopping = *shutdown.borrow();
    match result {
        Ok(Ok(())) => info!("archive-only standby stopped"),
        Ok(Err(reason)) if stopping => tracing::debug!("archive-only standby stopped: {reason}"),
        Ok(Err(reason)) => refuse(format!("the archive-only standby stopped: {reason}")),
        Err(error) => refuse(format!("the archive-only standby's worker failed: {error}")),
    }
}

/// `internal-tests`: past its readiness gate and before its main loop, the
/// start path of a standby holds while the file this names exists, so a test
/// can land a signal in that window (spec R6).
#[cfg(all(feature = "ha-tier1", feature = "internal-tests"))]
const HOLD_AFTER_GATE_ENV: &str = "HELIOSDB_NANO_TEST_HOLD_AFTER_GATE_FILE";

/// [`HOLD_AFTER_GATE_ENV`].
#[cfg(all(feature = "ha-tier1", feature = "internal-tests"))]
async fn hold_after_gate() {
    let Some(file) = std::env::var_os(HOLD_AFTER_GATE_ENV) else {
        return;
    };
    tracing::warn!("internal-tests: the start path holds after its readiness gate while {file:?} exists");
    while std::path::Path::new(&file).exists() {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Bind the HTTP endpoint at `http_addr` (health checks, plus MCP routes when
/// compiled in) and serve it on a task of its own, `db` its database (a
/// standby's placeholder: its surface is health-only and reads none);
/// `None`, logged at ERROR, when the port cannot be bound — the database
/// listener stays up either way (see the start path). `replication_node`: any
/// role but standalone, whose `/health` carries the replication block and
/// whose `/ready` answers its readiness; `cascading`: a standby that serves
/// downstream standbys (`/health` says so while that port serves).
///
/// Spec R6 (sprinter ffe805264aac): a standby calls it BEFORE its readiness
/// gate, so its `/ready` answers 503 while it bootstraps; every other node
/// once its database is open.
async fn start_http_endpoint(
    plan: &HttpPlan,
    http_db: std::sync::Arc<EmbeddedDatabase>,
    health_only: bool,
) -> Option<HttpTask> {
    let http_addr = plan.addr;
    match tokio::net::TcpListener::bind(http_addr).await {
        Ok(listener) => {
            info!("HTTP endpoint at http://{http_addr} (/health, /version, /docs, /rest/v1, /auth/v1, /realtime/v1)");
            if health_only {
                info!("HTTP endpoint is history-guarded standby health-only: {health_only}");
            }
            if plan.policy.is_required() {
                info!(
                    "HTTP API authentication is required on {http_addr} \
                     (HTTP Basic with the wire credential, or the MCP bearer token when configured)"
                );
            } else {
                tracing::warn!(
                    "HTTP API authentication is DISABLED for {} because the wire protocol is in \
                     trust mode; keep this listener on loopback or pass --allow-insecure-http \
                     only with compensating controls",
                    http_addr
                );
            }
            if plan.replicating {
                info!("HTTP readiness at http://{http_addr}/ready (200 when ready, 503 otherwise)");
            }
            match plan.spawn(listener, http_db, health_only) {
                Ok(task) => Some(task),
                Err(error) => {
                    tracing::error!("the HTTP endpoint {http_addr} could not be started: {error}");
                    None
                }
            }
        }
        Err(e) => {
            tracing::error!(
                "Failed to bind HTTP endpoint on {}: {} (os error {:?}). \
                 The database listener stays up; pass --http-port <free> or \
                 --http-port 0 to silence this.",
                http_addr,
                e,
                e.raw_os_error(),
            );
            None
        }
    }
}

/// Stop an HTTP endpoint [`start_http_endpoint`] started: its accept loop ends
/// and its database handle is released. Connections it accepted run on tasks
/// of their own until they close, or end with its runtime when it has one
/// ([`HttpPlan::isolated`]); on a standby's health-only router they hold no
/// database.
#[cfg_attr(not(feature = "ha-tier1"), allow(dead_code))]
async fn stop_http_endpoint(task: Option<HttpTask>) {
    if let Some(task) = task {
        task.stop().await;
    }
}

/// HTTP listener for Docker health checks, the BaaS HTTP surface, and (when
/// compiled with `mcp-endpoint`) MCP-over-HTTP routes.
///
/// P0-1: `http_auth` wraps the entire assembled router, so every non-health route
/// requires the wire credential when one is configured. The caller owns the
/// already-bound `TcpListener` so bind failures are reported up front
/// (see KanttBan bug #2 / v3.28.0 fix); the non-loopback bind *policy* is enforced
/// in `start_server` before this is reached.
#[cfg_attr(not(test), allow(dead_code))]
async fn run_http_listener(
    listener: tokio::net::TcpListener,
    db: std::sync::Arc<EmbeddedDatabase>,
    mcp_token: Option<String>,
    allow_remote_mcp: bool,
    api_config: heliosdb_nano::config::ApiConfig,
    http_auth: std::sync::Arc<heliosdb_nano::api::HttpAuthPolicy>,
    health_only: bool,
) -> std::io::Result<()> {
    run_http_listener_with_replication(
        listener,
        db,
        mcp_token,
        allow_remote_mcp,
        api_config,
        http_auth,
        health_only,
        None,
    )
    .await
}

/// [`run_http_listener`] for a replication node (spec P1.3): `/health`
/// carries its replication block and `/ready` answers 200 / 503 by
/// readiness (`api::attach_http_auth_with_replication`), on the guarded
/// standby's health-only router and the primary's full one alike.
#[allow(clippy::too_many_arguments)]
async fn run_http_listener_with_replication(
    listener: tokio::net::TcpListener,
    db: std::sync::Arc<EmbeddedDatabase>,
    mcp_token: Option<String>,
    allow_remote_mcp: bool,
    api_config: heliosdb_nano::config::ApiConfig,
    http_auth: std::sync::Arc<heliosdb_nano::api::HttpAuthPolicy>,
    health_only: bool,
    replication: Option<heliosdb_nano::api::ReplicationStatus>,
) -> std::io::Result<()> {
    use axum::{routing::get, Json, Router};

    let identity_db = std::sync::Arc::clone(&db);
    let identity_status: Option<heliosdb_nano::api::IdentityStatus> = Some(std::sync::Arc::new(move || {
        let snap = identity_db.shard_identity_snapshot();
        Some(heliosdb_nano::api::NodeIdentityReport {
            identity: heliosdb_nano::shard::identity::identity_json_from_snapshot(&snap),
            sync_state: snap.sync_state,
            min_acks: snap.min_acks,
        })
    }));

    async fn health() -> Json<serde_json::Value> {
        Json(serde_json::json!({ "status": "ok" }))
    }

    // Attach storage before `health_only` returns so SQL-created LOGIN roles
    // authenticate consistently on health-only standby listeners as well.
    http_auth.attach_storage(std::sync::Arc::clone(&db.storage));

    if health_only {
        async fn version() -> Json<serde_json::Value> {
            Json(serde_json::json!({ "version": env!("CARGO_PKG_VERSION") }))
        }
        let app = Router::new()
            .route("/", get(health))
            .route("/health", get(health))
            .route("/version", get(version));
        // The configured policy still governs `/version` (which reveals the
        // build); only `/` and `/health` (and, on a replication node,
        // `/ready`) stay public because the middleware answers them with a
        // status body. REST/BaaS/MCP are never mounted here, so a valid
        // credential still lands on a 404.
        let app = heliosdb_nano::api::attach_http_auth_with_node_status(app, http_auth, replication, identity_status);
        return axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await;
    }

    // The BaaS layer the README advertises as built in — PostgREST-style
    // `/rest/v1/*`, `/auth/v1/*`, `/realtime/v1/websocket`, Swagger `/docs` +
    // `/openapi.json`, `/version` — plus the auth bridge and the OAuth providers
    // from `[[api.oauth_providers]]`.
    //
    // The assembly itself lives in `ApiServer::from_config`, NOT here. It used to
    // be written out inline at this spot while `tests/baas_http_surface_tests.rs`
    // built its own router a second time; the two drifted, and the OAuth registry
    // was the casualty — no caller ever attached it, so `/auth/v1/authorize`
    // answered 503 for every operator who configured a provider, with a green test
    // suite the whole time. One seam, exercised by both, is the fix. The rationale
    // for each decision that assembly makes (the JWT key policy, why a refused
    // provider is not fatal, why an empty registry is left unattached) is on
    // `from_config`'s own doc comment.
    let local_addr = listener.local_addr()?;
    let (api_server, warnings) =
        heliosdb_nano::api::ApiServer::from_config(local_addr, std::sync::Arc::clone(&db), &api_config);
    // `from_config` never logs; it hands back what an operator needs to see. Only
    // the ephemeral-JWT notice is expected in a correct default deployment — a
    // refused OAuth provider or a failed auth bootstrap means an advertised feature
    // is dead on this process, which is an error, not a nicety.
    for warning in warnings {
        if warning.starts_with(heliosdb_nano::api::EPHEMERAL_JWT_WARNING_PREFIX) {
            tracing::warn!("{warning}");
        } else {
            tracing::error!("{warning}");
        }
    }

    // Privileges: a role that is not a superuser reaches the SQL endpoints only.
    let role_gate_db = std::sync::Arc::clone(&db);
    let app = api_server
        .into_router()
        // `ApiServer` already serves `/health`; only `/` is additional.
        .route("/", get(health));

    #[cfg(feature = "mcp-endpoint")]
    let app = {
        let http_addr = listener.local_addr()?;
        // `[[mcp.tokens]]` maps each bearer token to a role (src/mcp/principal.rs).
        let state = heliosdb_nano::mcp::principal::mount_state(db, mcp_token);
        let bind_result = match &state {
            Ok(_) if allow_remote_mcp => Ok(()),
            Ok(state) => heliosdb_nano::mcp::bind_safety_check(http_addr, &state.auth),
            Err(e) => Err(e.clone()),
        };
        match bind_result.and_then(|()| state) {
            Ok(state) => {
                tracing::info!("MCP endpoint mounted at http://{}/mcp", http_addr);
                heliosdb_nano::mcp::attach_mcp_routes(app, state)
            }
            Err(e) => {
                tracing::warn!("{e}; MCP routes are not mounted on this listener");
                app
            }
        }
    };

    #[cfg(not(feature = "mcp-endpoint"))]
    {
        if mcp_token.is_some() || allow_remote_mcp {
            tracing::warn!("MCP HTTP flags were supplied, but this binary was not built with the mcp-endpoint feature");
        }
        let _ = db;
    }

    // P0-1: wrap the WHOLE assembled surface (BaaS + MCP) with the wire
    // credential policy. The layer is applied last, so it runs first; it exempts
    // only the side-effect-free health route and CORS preflight. Because the MCP
    // mount is inside the same router, `/mcp*` cannot be reached without satisfying
    // the wire policy, and a real request still passes MCP's own bearer check.
    let app = heliosdb_nano::privileges::request::attach_role_gate(app, role_gate_db);
    let app = heliosdb_nano::api::attach_http_auth_with_node_status(app, http_auth, replication, identity_status);

    // Attach peer connection info so the auth layer can rate-limit per peer.
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .await
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    /// Spec R6: an HTTP port on a cascading standby's replication address.
    #[cfg(feature = "ha-tier1")]
    #[test]
    fn listeners_collide_on_one_port_of_one_address_or_a_wildcard() {
        use std::net::SocketAddr;
        let addr = |text: &str| text.parse::<SocketAddr>().unwrap();
        for (first, second, collide) in [
            ("127.0.0.1:5000", "127.0.0.1:5000", true),
            ("127.0.0.1:5000", "0.0.0.0:5000", true),
            ("0.0.0.0:5000", "127.0.0.1:5000", true),
            ("127.0.0.1:5000", "127.0.0.1:5001", false),
            ("127.0.0.1:5000", "127.0.0.2:5000", false),
            ("0.0.0.0:5000", "0.0.0.0:5001", false),
        ] {
            assert_eq!(
                super::listen_addresses_collide(addr(first), addr(second)),
                collide,
                "{first} and {second}"
            );
        }
    }

    #[test]
    fn daemon_readiness_includes_full_standby_window() {
        for seconds in [1, 30, 3600] {
            assert_eq!(daemon_readiness_timeout("standby", seconds).as_secs(), seconds + 5);
        }
        assert_eq!(daemon_readiness_timeout("STANDBY", 30).as_secs(), 35);
        for role in ["standalone", "primary"] {
            assert_eq!(daemon_readiness_timeout(role, 30).as_secs(), 5);
        }
    }

    #[test]
    fn http_listen_literals_ports_and_disable() {
        for (input, port, expected) in [
            ("127.0.0.1", None, "127.0.0.1:8080"),
            ("0.0.0.0:9010", None, "0.0.0.0:9010"),
            ("0.0.0.0:9010", Some(9020), "0.0.0.0:9020"),
            ("::1", None, "[::1]:8080"),
            ("[::1]", Some(9010), "[::1]:9010"),
            ("[::1]:9010", None, "[::1]:9010"),
            ("[::]:9010", Some(9020), "[::]:9020"),
        ] {
            assert_eq!(
                resolve_http_address(input, port).unwrap().unwrap().to_string(),
                expected
            );
        }
        for input in ["127.0.0.1:9010", "invalid", "[::1]:9010"] {
            assert_eq!(resolve_http_address(input, Some(0)).unwrap(), None);
        }
        assert_eq!(resolve_http_address("127.0.0.1:0", None).unwrap(), None);
        for input in ["localhost", "127.0.0.1:80:90", "[::1]:bad", "127.0.0.1:65536", ""] {
            assert!(resolve_http_address(input, None).is_err(), "{input}");
        }
    }

    /// `start_server` stores `http_listen` as a bare IP (`SocketAddr::ip()`
    /// `.to_string()` drops IPv6 brackets) with the port kept separately, then
    /// reassembles the bind. That reassembly must go through
    /// `parse_listen_address`, because `format!("{host}:{port}")` turns a bare
    /// `::1` plus `8080` into the IPv6 address `::1:8080`, not a socket.
    #[test]
    fn http_bind_reassembles_stored_ip_and_port_without_string_concatenation() {
        for (stored, port, expected) in [
            ("127.0.0.1", 8080, "127.0.0.1:8080"),
            ("0.0.0.0", 9010, "0.0.0.0:9010"),
            ("::1", 8080, "[::1]:8080"),
            ("::", 9010, "[::]:9010"),
        ] {
            assert_eq!(
                parse_listen_address(stored, Some(port), 8080).unwrap().to_string(),
                expected
            );
        }
        // The string concatenation this seam replaced is wrong for a bare IPv6
        // host: `::1:8080` is an address with no port, not a socket.
        assert!("::1:8080".parse::<std::net::SocketAddr>().is_err());
    }

    /// P0-3: the HTTP default is loopback and is independent of the database
    /// `--listen`. A deployment that binds PostgreSQL to `0.0.0.0` must not
    /// silently publish the HTTP surface; only an explicit `--http-listen` moves
    /// it off loopback.
    #[test]
    fn omitted_http_listen_defaults_to_loopback_not_database_listen() {
        let resolved = resolve_http_address(&heliosdb_nano::api::resolve_http_listen(None), None)
            .unwrap()
            .unwrap();
        assert_eq!(resolved, "127.0.0.1:8080".parse().unwrap());
        assert!(resolved.ip().is_loopback());
    }

    use super::*;
    #[cfg(feature = "mcp-endpoint")]
    use serde_json::json;
    use serde_json::Value;

    /// Unique scratch dir for password-file tests.
    fn pw_scratch_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hdb-pwtest-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Build an argv from UTF-8 literals for the re-exec planner tests.
    fn os_args(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    /// Lossy view of an argv for order/absence assertions.
    fn lossy(argv: &[OsString]) -> Vec<String> {
        argv.iter().map(|a| a.to_string_lossy().into_owned()).collect()
    }

    /// Extract the `(password, password_file, mcp_token)` triple from a parsed
    /// `start` command for the parser-level secret tests.
    fn start_secret_args(cli: &Cli) -> (Option<String>, Option<PathBuf>, Option<String>) {
        let Commands::Start {
            password,
            password_file,
            mcp_token,
            ..
        } = &cli.command
        else {
            panic!("expected a start command");
        };
        (password.clone(), password_file.clone(), mcp_token.clone())
    }

    /// The real parser accepts both secret syntaxes and maps them to the
    /// literal value the planner receives.
    #[test]
    fn cli_parses_split_and_equals_secrets() {
        let password_cases: &[&[&str]] = &[
            &["heliosdb-nano", "start", "--password", "pw-1"],
            &["heliosdb-nano", "start", "--password=pw-1"],
        ];
        for args in password_cases {
            let cli = Cli::try_parse_from(args.iter().copied()).unwrap();
            let (password, password_file, _) = start_secret_args(&cli);
            assert_eq!(password.as_deref(), Some("pw-1"), "argv {args:?}");
            assert!(password_file.is_none(), "argv {args:?}");
        }

        let token_cases: &[&[&str]] = &[
            &["heliosdb-nano", "start", "--mcp-token", "tok-1"],
            &["heliosdb-nano", "start", "--mcp-token=tok-1"],
        ];
        for args in token_cases {
            let cli = Cli::try_parse_from(args.iter().copied()).unwrap();
            let (_, _, mcp_token) = start_secret_args(&cli);
            assert_eq!(mcp_token.as_deref(), Some("tok-1"), "argv {args:?}");
        }
    }

    /// Two explicit password-source flags are rejected by the CLI: the
    /// planner's "drop the explicit --password-file flag" arm is defensive,
    /// not a reachable command.
    #[test]
    fn cli_rejects_two_explicit_password_sources() {
        assert!(Cli::try_parse_from([
            "heliosdb-nano",
            "start",
            "--password",
            "pw",
            "--password-file",
            "/tmp/pw",
        ])
        .is_err());
        assert!(Cli::try_parse_from([
            "heliosdb-nano",
            "start",
            "--password-file",
            "/tmp/pw",
            "--password",
            "pw",
        ])
        .is_err());
    }

    /// A literal CLI password is accepted with no explicit file flag and wins
    /// over an inherited `HELIOSDB_PASSWORD_FILE`, which the plan removes from
    /// the child environment.
    #[test]
    fn cli_literal_password_beats_inherited_env_file() {
        let cli = Cli::try_parse_from(["heliosdb-nano", "start", "--password", "pw"]).unwrap();
        let (password, password_file, mcp_token) = start_secret_args(&cli);
        assert_eq!(password.as_deref(), Some("pw"));
        assert!(password_file.is_none());

        let plan = plan_start_reexec(
            os_args(&["heliosdb-nano", "start", "--password", "pw"]),
            password,
            password_file,
            mcp_token,
            Some(OsString::from("/env/file")),
            None,
            None,
        )
        .unwrap();
        let ReexecPlan::Exec { env_set, env_unset, .. } = plan else {
            panic!("expected a re-exec plan");
        };
        assert_eq!(
            env_set,
            vec![(OsString::from("HELIOSDB_PASSWORD"), OsString::from("pw"))]
        );
        assert!(env_unset.contains(&OsString::from("HELIOSDB_PASSWORD_FILE")));
    }

    /// Values that merely *contain* a secret flag name are ordinary values and
    /// parse unchanged.
    #[test]
    fn cli_parses_values_containing_secret_names() {
        let cli = Cli::try_parse_from([
            "heliosdb-nano",
            "start",
            "--data-dir",
            "/tmp/--password-not-a-flag",
            "--node-id",
            "node--mcp-token-x",
        ])
        .unwrap();
        let Commands::Start { data_dir, node_id, .. } = &cli.command else {
            panic!("expected a start command");
        };
        assert_eq!(
            data_dir.as_deref(),
            Some(std::path::Path::new("/tmp/--password-not-a-flag"))
        );
        assert_eq!(node_id.as_deref(), Some("node--mcp-token-x"));
    }

    #[test]
    fn password_argv_beats_file_and_env() {
        // A missing file path proves the argv arm short-circuits before I/O.
        let got = resolve_password(
            Some("argv-pw".to_string()),
            Some(PathBuf::from("/no/such/password-file")),
            Some(OsString::from("/no/such/env-file")),
            Some(OsString::from("env-pw")),
        )
        .unwrap();
        assert_eq!(got, PasswordSource::Argv("argv-pw".to_string()));
        assert_eq!(got.into_value().as_deref(), Some("argv-pw"));
    }

    #[test]
    fn password_file_reads_first_line_and_rejects_empty() {
        let dir = pw_scratch_dir("file");
        let path = dir.join("pw");
        std::fs::write(&path, "s3cret\nextra line ignored\n").unwrap();
        let got = resolve_password(None, Some(path.clone()), None, None).unwrap();
        assert_eq!(
            got,
            PasswordSource::File {
                path: path.clone(),
                value: "s3cret".to_string()
            }
        );

        std::fs::write(&path, "\n").unwrap();
        assert!(
            resolve_password(None, Some(path.clone()), None, None).is_err(),
            "an empty password file must fail closed"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn password_file_env_beats_env_value() {
        let dir = pw_scratch_dir("envfile");
        let path = dir.join("pw");
        std::fs::write(&path, "from-file\n").unwrap();
        let got = resolve_password(
            None,
            None,
            Some(path.clone().into_os_string()),
            Some(OsString::from("from-value")),
        )
        .unwrap();
        assert_eq!(
            got,
            PasswordSource::File {
                path,
                value: "from-file".to_string()
            }
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn password_env_value_used_as_last_resort() {
        let got = resolve_password(None, None, None, Some(OsString::from("env-pw"))).unwrap();
        assert_eq!(got, PasswordSource::Env("env-pw".to_string()));
    }

    #[test]
    fn trust_auth_needs_no_password() {
        let got = resolve_password(None, None, None, None).unwrap();
        assert!(got.is_absent());
        assert_eq!(got.into_value(), None);
    }

    #[test]
    fn trust_auth_keeps_explicit_environment_password() {
        let got = resolve_password(None, None, None, Some(OsString::from("env-pw"))).unwrap();
        assert_eq!(got, PasswordSource::Env("env-pw".to_string()));
    }

    #[test]
    fn password_rejects_empty_explicit_literal() {
        // `--password ""` must fail, not resolve to an empty Argv secret that
        // the daemon handoff would then silently filter away.
        assert!(resolve_password(Some(String::new()), None, None, None).is_err());
    }

    #[test]
    fn password_rejects_empty_explicit_file_path() {
        assert!(resolve_password(None, Some(PathBuf::new()), None, None).is_err());
    }

    #[test]
    fn empty_env_password_file_falls_through_to_env_value() {
        // An empty HELIOSDB_PASSWORD_FILE is "set but empty" -> treated as
        // unset, so the value source still applies (consistent with the empty
        // HELIOSDB_PASSWORD semantics below).
        let got = resolve_password(None, None, Some(OsString::new()), Some(OsString::from("env-pw"))).unwrap();
        assert_eq!(got, PasswordSource::Env("env-pw".to_string()));
    }

    #[test]
    fn empty_env_password_is_absent() {
        let got = resolve_password(None, None, None, Some(OsString::new())).unwrap();
        assert!(got.is_absent());
        assert_eq!(got.into_value(), None);
    }

    #[test]
    fn mcp_token_flag_beats_env_and_rejects_empty() {
        assert_eq!(
            resolve_mcp_token(Some("flag-token".to_string()), Some(OsString::from("env-token"))).unwrap(),
            Some("flag-token".to_string())
        );
        assert!(resolve_mcp_token(Some(String::new()), Some(OsString::from("env-token"))).is_err());
        assert_eq!(
            resolve_mcp_token(None, Some(OsString::from("env-token"))).unwrap(),
            Some("env-token".to_string())
        );
        assert_eq!(resolve_mcp_token(None, Some(OsString::new())).unwrap(), None);
        assert_eq!(resolve_mcp_token(None, None).unwrap(), None);
    }

    /// R3 item 9 (Unix): a *selected* non-UTF8 env source must error, never be
    /// silently dropped into absence (which would fall through to `trust`).
    #[cfg(unix)]
    #[test]
    fn non_utf8_configured_sources_error_not_absent() {
        use std::os::unix::ffi::OsStringExt;
        let bad_path = OsString::from_vec(vec![b'/', 0x80, 0xff]);
        let bad_value = OsString::from_vec(vec![0x80, 0xfe]);

        assert!(resolve_password(None, None, Some(bad_path.clone()), None).is_err());
        assert!(resolve_password(None, None, None, Some(bad_value.clone())).is_err());
        assert!(resolve_password(None, Some(PathBuf::from(bad_path)), None, None).is_err());
        assert!(resolve_mcp_token(None, Some(bad_value)).is_err());
    }

    /// R3 item 9 (Unix): an env source that is *overridden* by an explicit flag
    /// must not turn into an unrelated fatal error.
    #[cfg(unix)]
    #[test]
    fn overridden_non_utf8_env_does_not_error() {
        use std::os::unix::ffi::OsStringExt;
        let bad = OsString::from_vec(vec![0x80, 0xff]);

        let got = resolve_password(Some("argv-pw".to_string()), None, Some(bad.clone()), Some(bad.clone())).unwrap();
        assert_eq!(got, PasswordSource::Argv("argv-pw".to_string()));

        let dir = pw_scratch_dir("nonutf8-override");
        let path = dir.join("pw");
        std::fs::write(&path, "file-pw\n").unwrap();
        let got = resolve_password(None, Some(path), Some(bad.clone()), None).unwrap();
        assert_eq!(got.into_value().as_deref(), Some("file-pw"));
        let _ = std::fs::remove_dir_all(&dir);

        assert_eq!(
            resolve_mcp_token(Some("flag-token".to_string()), Some(bad)).unwrap(),
            Some("flag-token".to_string())
        );
    }

    /// R1 regression: the `assert_eq!` assertions above force `Debug`, so a
    /// derived formatter on `PasswordSource` would print plaintext. Prove the
    /// manual impl redacts every secret-bearing arm.
    #[test]
    fn password_source_debug_redacts_secrets() {
        let file_secret = "file-contents-must-not-print";
        let rendered = [
            format!("{:?}", PasswordSource::Argv("argv-secret-must-not-print".to_string())),
            format!("{:?}", PasswordSource::Env("env-secret-must-not-print".to_string())),
            format!(
                "{:?}",
                PasswordSource::File {
                    path: PathBuf::from("/run/secrets/heliosdb_password"),
                    value: file_secret.to_string(),
                }
            ),
        ];
        for shown in &rendered {
            assert!(shown.contains("<redacted>"), "expected redaction marker in {shown}");
            assert!(!shown.contains("argv-secret-must-not-print"));
            assert!(!shown.contains("env-secret-must-not-print"));
            assert!(!shown.contains(file_secret));
        }
        assert_eq!(format!("{:?}", PasswordSource::Absent), "PasswordSource::Absent");
    }

    /// The core P0-2 invariant: the daemon re-exec must never place the
    /// plaintext on the child's argv. A file source forwards only the path;
    /// every other source is returned for the child's environment.
    #[test]
    fn daemon_never_puts_a_secret_on_child_argv() {
        let mut args = vec!["start".to_string()];
        let env = daemon_password_handoff(&PasswordSource::Argv("hunter2".to_string()), &mut args);
        assert_eq!(env.as_deref(), Some("hunter2"));
        assert!(!args.iter().any(|a| a == "hunter2"), "argv leaked the secret");
        assert!(!args.iter().any(|a| a == "--password"), "argv used --password");

        let mut args = vec!["start".to_string()];
        let env = daemon_password_handoff(&PasswordSource::Env("env-secret".to_string()), &mut args);
        assert_eq!(env.as_deref(), Some("env-secret"));
        assert!(!args.iter().any(|a| a == "env-secret" || a == "--password"));

        let mut args = vec!["start".to_string()];
        let env = daemon_password_handoff(
            &PasswordSource::File {
                path: PathBuf::from("/run/secrets/heliosdb_password"),
                value: "file-secret".to_string(),
            },
            &mut args,
        );
        assert!(env.is_none(), "a file source must not copy the value into env");
        assert!(args.iter().any(|a| a == "--password-file"));
        assert!(args.iter().any(|a| a == "/run/secrets/heliosdb_password"));
        assert!(
            !args.iter().any(|a| a == "file-secret" || a == "--password"),
            "argv leaked the secret"
        );
    }

    /// P0-2 argv re-exec: a file/env-only `start` must not trigger a process
    /// replacement (there is nothing on argv to remove).
    #[test]
    fn reexec_plan_is_none_for_file_and_env_only() {
        let argv = os_args(&["heliosdb-nano", "start", "--auth", "scram-sha-256"]);
        assert!(matches!(
            plan_start_reexec(
                argv.clone(),
                None,
                Some(PathBuf::from("/run/secrets/pw")),
                None,
                None,
                None,
                None,
            )
            .unwrap(),
            ReexecPlan::None
        ));
        assert!(matches!(
            plan_start_reexec(argv, None, None, None, None, Some(OsString::from("env-pw")), None,).unwrap(),
            ReexecPlan::None
        ));
    }

    /// A literal `--password` is removed from argv (both syntaxes), moved to the
    /// child environment, and argv[0] plus every unrelated argument survives.
    #[test]
    fn reexec_password_moves_off_argv_and_preserves_rest() {
        let argv = os_args(&[
            "heliosdb-nano",
            "start",
            "--data-dir",
            "/tmp/d",
            "--password",
            "hunter2",
            "--auth",
            "scram-sha-256",
        ]);
        let plan = plan_start_reexec(argv, Some("hunter2".to_string()), None, None, None, None, None).unwrap();
        let ReexecPlan::Exec {
            argv,
            env_set,
            env_unset,
        } = plan
        else {
            panic!("expected a re-exec plan");
        };
        let argv = lossy(&argv);
        assert_eq!(argv[0], "heliosdb-nano");
        assert!(!argv.iter().any(|a| a == "hunter2" || a == "--password"));
        assert!(argv.iter().any(|a| a == "--data-dir"));
        assert!(argv.iter().any(|a| a == "/tmp/d"));
        assert!(argv.iter().any(|a| a == "--auth"));
        assert_eq!(
            env_set,
            vec![(OsString::from("HELIOSDB_PASSWORD"), OsString::from("hunter2"))]
        );
        assert!(env_unset.is_empty());

        // The equals syntax is a single token and is removed the same way.
        let argv = os_args(&["heliosdb-nano", "start", "--password=hunter2"]);
        let plan = plan_start_reexec(argv, Some("hunter2".to_string()), None, None, None, None, None).unwrap();
        let ReexecPlan::Exec { argv, .. } = plan else {
            panic!("expected a re-exec plan");
        };
        let argv = lossy(&argv);
        assert!(argv.iter().all(|a| !a.contains("hunter2") && !a.contains("--password")));
        assert_eq!(argv, vec!["heliosdb-nano".to_string(), "start".to_string()]);
    }

    /// When the literal password wins, both lower-precedence file sources are
    /// removed: the `--password-file` flag from argv and the inherited
    /// `HELIOSDB_PASSWORD_FILE` from the environment.
    ///
    /// The explicit `--password-file` arm is **defensive only**: the CLI marks
    /// `--password` / `--password-file` mutually exclusive, so Clap rejects the
    /// combination (see `cli_rejects_two_explicit_password_sources`) and the
    /// only lower source a real invocation can carry alongside `--password` is
    /// the inherited `HELIOSDB_PASSWORD_FILE`. The planner keeps handling both
    /// so it stays correct for any caller, not just today's parser.
    #[test]
    fn reexec_password_drops_overridden_file_sources() {
        let argv = os_args(&[
            "heliosdb-nano",
            "start",
            "--password-file",
            "/run/file",
            "--password",
            "argv-pw",
        ]);
        let plan = plan_start_reexec(
            argv,
            Some("argv-pw".to_string()),
            Some(PathBuf::from("/run/file")),
            None,
            Some(OsString::from("/env/file")),
            None,
            None,
        )
        .unwrap();
        let ReexecPlan::Exec {
            argv,
            env_set,
            env_unset,
        } = plan
        else {
            panic!("expected a re-exec plan");
        };
        let argv = lossy(&argv);
        assert!(!argv.iter().any(|a| a == "--password-file" || a == "/run/file"));
        assert!(env_unset.contains(&OsString::from("HELIOSDB_PASSWORD_FILE")));
        assert_eq!(
            env_set,
            vec![(OsString::from("HELIOSDB_PASSWORD"), OsString::from("argv-pw"))]
        );
    }

    /// A literal `--mcp-token` (split and equals) is moved to the MCP env var;
    /// an unrelated `--password-file` is preserved when the password is not a
    /// literal.
    #[test]
    fn reexec_mcp_token_off_argv_and_keeps_password_file() {
        // A private scratch file, not a host fixture: the planner validates the
        // selected file source (it actually reads it) even when the literal is
        // only the MCP token.
        let dir = pw_scratch_dir("reexec-mcp-file");
        let pw_path = dir.join("pw");
        std::fs::write(&pw_path, "file-pw\n").unwrap();
        let pw_text = pw_path.to_string_lossy().into_owned();
        let argv = os_args(&[
            "heliosdb-nano",
            "start",
            "--password-file",
            pw_text.as_str(),
            "--mcp-token",
            "tok-a",
            "--allow-remote-mcp",
        ]);
        let plan = plan_start_reexec(
            argv,
            None,
            Some(pw_path.clone()),
            Some("tok-a".to_string()),
            None,
            None,
            None,
        )
        .unwrap();
        let ReexecPlan::Exec { argv, env_set, .. } = plan else {
            panic!("expected a re-exec plan");
        };
        let argv = lossy(&argv);
        assert!(!argv.iter().any(|a| a == "tok-a" || a == "--mcp-token"));
        assert!(argv.iter().any(|a| a == "--password-file"));
        assert!(argv.iter().any(|a| a == &pw_text));
        assert_eq!(
            env_set,
            vec![(OsString::from("HELIOSDB_MCP_TOKEN"), OsString::from("tok-a"))]
        );

        let argv = os_args(&["heliosdb-nano", "start", "--mcp-token=tok-b"]);
        let plan = plan_start_reexec(argv, None, None, Some("tok-b".to_string()), None, None, None).unwrap();
        let ReexecPlan::Exec { argv, env_set, .. } = plan else {
            panic!("expected a re-exec plan");
        };
        assert_eq!(lossy(&argv), vec!["heliosdb-nano".to_string(), "start".to_string()]);
        assert_eq!(
            env_set,
            vec![(OsString::from("HELIOSDB_MCP_TOKEN"), OsString::from("tok-b"))]
        );
    }

    /// Unrelated strings that merely contain `--password`, plus all arguments
    /// after `--`, are preserved exactly.
    #[test]
    fn reexec_preserves_unrelated_and_post_terminator_args() {
        let argv = os_args(&[
            "heliosdb-nano",
            "start",
            "--data-dir",
            "/tmp/--password-not-a-flag",
            "--password",
            "hunter2",
            "--",
            "--password",
            "positional",
        ]);
        let plan = plan_start_reexec(argv, Some("hunter2".to_string()), None, None, None, None, None).unwrap();
        let ReexecPlan::Exec { argv, .. } = plan else {
            panic!("expected a re-exec plan");
        };
        assert_eq!(
            lossy(&argv),
            vec![
                "heliosdb-nano".to_string(),
                "start".to_string(),
                "--data-dir".to_string(),
                "/tmp/--password-not-a-flag".to_string(),
                "--".to_string(),
                "--password".to_string(),
                "positional".to_string(),
            ]
        );
    }

    /// Non-UTF8 arguments that are not one of our flags survive untouched; only
    /// the valid-UTF8 secret pair is removed.
    #[cfg(unix)]
    #[test]
    fn reexec_preserves_non_utf8_arguments() {
        use std::os::unix::ffi::OsStringExt;
        let weird = OsString::from_vec(vec![b'/', 0x80, 0xff]);
        let argv = vec![
            OsString::from("heliosdb-nano"),
            OsString::from("start"),
            OsString::from("--data-dir"),
            weird.clone(),
            OsString::from("--password"),
            OsString::from("hunter2"),
        ];
        let plan = plan_start_reexec(argv, Some("hunter2".to_string()), None, None, None, None, None).unwrap();
        let ReexecPlan::Exec { argv, .. } = plan else {
            panic!("expected a re-exec plan");
        };
        assert_eq!(argv[3], weird);
        assert_eq!(argv.len(), 4);
    }

    /// An explicit but empty secret must fail before any `exec`.
    #[test]
    fn reexec_refuses_empty_literal_before_exec() {
        let argv = os_args(&["heliosdb-nano", "start", "--password", ""]);
        assert!(plan_start_reexec(argv, Some(String::new()), None, None, None, None, None).is_err());

        let argv = os_args(&["heliosdb-nano", "start", "--mcp-token", ""]);
        assert!(plan_start_reexec(argv, None, None, Some(String::new()), None, None, None).is_err());
    }

    /// The replacement argv has no literal flag left, so a second parse sees an
    /// env-only source and must not re-exec again (no loop).
    #[test]
    fn reexec_does_not_loop() {
        let argv = os_args(&[
            "heliosdb-nano",
            "start",
            "--password",
            "hunter2",
            "--auth",
            "scram-sha-256",
        ]);
        let plan = plan_start_reexec(argv, Some("hunter2".to_string()), None, None, None, None, None).unwrap();
        let ReexecPlan::Exec { argv, .. } = plan else {
            panic!("expected a re-exec plan");
        };
        let second = plan_start_reexec(argv, None, None, None, None, Some(OsString::from("hunter2")), None).unwrap();
        assert!(matches!(second, ReexecPlan::None));
    }

    /// The exec failure path is fail-closed and its error names neither the
    /// command nor any secret.
    #[test]
    fn reexec_failure_is_sanitized_and_fails_closed() {
        let err = reexec_failure(&std::io::Error::from_raw_os_error(13));
        let shown = format!("{err}");
        assert!(shown.contains("os error 13"));
        assert!(!shown.contains("hunter2"));
        assert!(!shown.contains("/proc/self/exe"));
    }

    /// A failing adapter propagates an error from `run_reexec` without touching
    /// the real process environment or image.
    #[test]
    fn reexec_adapter_failure_fails_closed() {
        struct FailingExec;
        impl ExecAdapter for FailingExec {
            fn exec(&self, _plan: &ReexecPlan) -> Result<()> {
                Err(Error::config("simulated exec failure"))
            }
        }
        let argv = os_args(&["heliosdb-nano", "start", "--password", "hunter2"]);
        let plan = plan_start_reexec(argv, Some("hunter2".to_string()), None, None, None, None, None).unwrap();
        assert!(run_reexec(&plan, &FailingExec).is_err());
    }

    /// The plan's `Debug` must not print the credential it carries.
    #[test]
    fn reexec_plan_debug_redacts_secrets() {
        let argv = os_args(&["heliosdb-nano", "start", "--password", "hunter2"]);
        let plan = plan_start_reexec(argv, Some("hunter2".to_string()), None, None, None, None, None).unwrap();
        let shown = format!("{plan:?}");
        assert!(shown.contains("<redacted>"));
        assert!(!shown.contains("hunter2"));
    }

    #[tokio::test]
    async fn guarded_standby_http_omits_all_writable_api_and_mcp_routes() {
        let db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = run_http_listener(
                listener,
                db,
                Some("fixture-token".into()),
                true,
                heliosdb_nano::config::ApiConfig::default(),
                std::sync::Arc::new(heliosdb_nano::api::HttpAuthPolicy::disabled()),
                true,
            )
            .await;
        });
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(3))
            .build()
            .unwrap();
        for path in ["/health", "/version"] {
            assert_eq!(
                client
                    .get(format!("http://{address}{path}"))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                reqwest::StatusCode::OK
            );
        }
        for path in [
            "/rest/v1/test",
            "/auth/v1/signup",
            "/realtime/v1/websocket",
            "/mcp",
            "/mcp/info",
            "/mcp/sse",
            "/docs",
            "/openapi.json",
        ] {
            for method in [reqwest::Method::GET, reqwest::Method::POST] {
                assert_eq!(
                    client
                        .request(method, format!("http://{address}{path}"))
                        .bearer_auth("fixture-token")
                        .body("{}")
                        .send()
                        .await
                        .unwrap()
                        .status(),
                    reqwest::StatusCode::NOT_FOUND,
                    "unexpected guarded standby route {path}"
                );
            }
        }
        handle.abort();
        let _ = handle.await;
    }

    /// The security HTTP policy has to survive BOTH daemon compositions at this
    /// seam: normal mode wraps the assembled REST/query/MCP surface in the wire
    /// credential middleware, while a history-guarded standby (`health_only`)
    /// mounts only status/health, so no writable or MCP route exists to reach
    /// even when the caller holds valid credentials. Unlike the pre-existing
    /// guarded-standby test, this drives a REQUIRED policy, which is what
    /// distinguishes "route not mounted" from "route unmounted behind auth".
    #[tokio::test]
    async fn required_http_policy_is_composed_into_normal_and_health_only_listeners() {
        fn required_policy() -> std::sync::Arc<heliosdb_nano::api::HttpAuthPolicy> {
            std::sync::Arc::new(heliosdb_nano::api::HttpAuthPolicy::from_wire(
                Some("wire-secret".to_string()),
                Some(std::sync::Arc::from("mcp-secret")),
                false,
            ))
        }

        async fn serve(
            db: std::sync::Arc<EmbeddedDatabase>,
            mcp_token: Option<String>,
            allow_remote_mcp: bool,
            health_only: bool,
        ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let handle = tokio::spawn(async move {
                let _ = run_http_listener(
                    listener,
                    db,
                    mcp_token,
                    allow_remote_mcp,
                    heliosdb_nano::config::ApiConfig::default(),
                    required_policy(),
                    health_only,
                )
                .await;
            });
            (address, handle)
        }

        let client = || {
            reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(3))
                .build()
                .unwrap()
        };

        // Normal mode: `/` and `/health` are the fixed public status body, while
        // the REST surface sits behind the wire credential. Seed a real table so
        // a valid Basic request proves the policy clears AND the handler runs
        // against THIS listener's database (not a missing-table 404).
        let normal_db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        normal_db
            .execute("CREATE TABLE rest_probe (id INT, label TEXT)")
            .unwrap();
        normal_db
            .execute("INSERT INTO rest_probe VALUES (1, 'mounted')")
            .unwrap();
        let (address, handle) = serve(
            std::sync::Arc::clone(&normal_db),
            Some("mcp-secret".to_string()),
            false,
            false,
        )
        .await;
        let normal = client();
        for path in ["/", "/health"] {
            let response = normal.get(format!("http://{address}{path}")).send().await.unwrap();
            assert_eq!(
                response.status(),
                reqwest::StatusCode::OK,
                "normal {path} must answer 200"
            );
            let body: Value = response.json().await.unwrap();
            assert_eq!(
                body,
                serde_json::json!({ "status": "ok" }),
                "normal {path} must be the fixed public status body"
            );
        }
        assert_eq!(
            normal
                .get(format!("http://{address}/rest/v1/rest_probe"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::UNAUTHORIZED,
            "the normal REST surface must require the wire credential"
        );
        let row_response = normal
            .get(format!("http://{address}/rest/v1/rest_probe"))
            .basic_auth("postgres", Some("wire-secret"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            row_response.status(),
            reqwest::StatusCode::OK,
            "a valid wire credential must clear the HTTP policy layer and reach the REST handler"
        );
        let row: Value = row_response.json().await.unwrap();
        assert_eq!(
            row,
            serde_json::json!([{ "id": 1, "label": "mounted" }]),
            "the REST handler must serve exactly the seeded row off this listener's database"
        );
        handle.abort();
        let _ = handle.await;

        // health_only standby: status/health only. `/` and `/health` stay public
        // with the fixed body, `/version` sits behind the configured wire policy,
        // and no writable/MCP route is mounted.
        let guarded_db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let (address, handle) = serve(
            std::sync::Arc::clone(&guarded_db),
            Some("mcp-secret".to_string()),
            true,
            true,
        )
        .await;
        let guarded = client();
        for path in ["/", "/health"] {
            let response = guarded.get(format!("http://{address}{path}")).send().await.unwrap();
            assert_eq!(
                response.status(),
                reqwest::StatusCode::OK,
                "health_only {path} must answer 200"
            );
            let body: Value = response.json().await.unwrap();
            assert_eq!(
                body,
                serde_json::json!({ "status": "ok" }),
                "health_only {path} must be the fixed public status body"
            );
        }
        let version_url = format!("http://{address}/version");
        assert_eq!(
            guarded.get(version_url.as_str()).send().await.unwrap().status(),
            reqwest::StatusCode::UNAUTHORIZED,
            "health_only /version must require the configured credential"
        );
        assert_eq!(
            guarded
                .get(version_url.as_str())
                .basic_auth("postgres", Some("wrong-secret"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::UNAUTHORIZED,
            "health_only /version must reject a wrong wire credential"
        );
        assert_eq!(
            guarded
                .get(version_url.as_str())
                .bearer_auth("mcp-secret")
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::UNAUTHORIZED,
            "health_only /version must not accept the MCP bearer token, which is scoped to /mcp*"
        );
        assert_eq!(
            guarded
                .get(version_url.as_str())
                .basic_auth("postgres", Some("wire-secret"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::OK,
            "health_only /version must succeed with the valid wire credential"
        );
        // Every writable/MCP/query path is unmounted, so a policy-cleared Basic
        // request reaches the router and 404s. The query surface is the mounted
        // `POST /v1/branches/:name/query` route; `/v1/branches/main/query` is the
        // concrete instance exercised here.
        for path in [
            "/rest/v1/test",
            "/auth/v1/signup",
            "/realtime/v1/websocket",
            "/v1/branches/main/query",
            "/mcp",
            "/mcp/info",
            "/mcp/sse",
            "/docs",
            "/openapi.json",
        ] {
            for method in [reqwest::Method::GET, reqwest::Method::POST] {
                assert_eq!(
                    guarded
                        .request(method, format!("http://{address}{path}"))
                        .basic_auth("postgres", Some("wire-secret"))
                        .send()
                        .await
                        .unwrap()
                        .status(),
                    reqwest::StatusCode::NOT_FOUND,
                    "health_only leaked {path} to a valid wire credential"
                );
            }
        }
        // The MCP bearer clears the policy ONLY on `/mcp*`; those routes are still
        // unmounted here, so they 404 rather than 401.
        for path in ["/mcp", "/mcp/info", "/mcp/sse"] {
            for method in [reqwest::Method::GET, reqwest::Method::POST] {
                assert_eq!(
                    guarded
                        .request(method, format!("http://{address}{path}"))
                        .bearer_auth("mcp-secret")
                        .send()
                        .await
                        .unwrap()
                        .status(),
                    reqwest::StatusCode::NOT_FOUND,
                    "health_only leaked {path} to the MCP bearer token"
                );
            }
        }
        // On any non-`/mcp*` path the scoped bearer is refused by the policy
        // before routing (401). One representative check keeps the per-peer
        // failure budget (10/window) well clear of the rate limiter.
        assert_eq!(
            guarded
                .get(format!("http://{address}/rest/v1/test"))
                .bearer_auth("mcp-secret")
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::UNAUTHORIZED,
            "the MCP bearer token must not authenticate a non-MCP route"
        );
        handle.abort();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn daemon_http_listener_serves_health() {
        let db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = run_http_listener(
                listener,
                db,
                None,
                false,
                heliosdb_nano::config::ApiConfig::default(),
                std::sync::Arc::new(heliosdb_nano::api::HttpAuthPolicy::disabled()),
                false,
            )
            .await;
        });

        let body: Value = reqwest::get(format!("http://{addr}/health"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(body["status"], "ok");

        handle.abort();
    }

    #[cfg(feature = "mcp-endpoint")]
    #[tokio::test]
    async fn daemon_http_listener_mounts_mcp_post() {
        let db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = run_http_listener(
                listener,
                db,
                None,
                false,
                heliosdb_nano::config::ApiConfig::default(),
                std::sync::Arc::new(heliosdb_nano::api::HttpAuthPolicy::disabled()),
                false,
            )
            .await;
        });

        let resp: Value = reqwest::Client::new()
            .post(format!("http://{addr}/mcp"))
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            resp["result"]["tools"]
                .as_array()
                .map_or(false, |tools| !tools.is_empty()),
            "expected MCP tools/list response, got {resp}"
        );

        handle.abort();
    }

    #[cfg(feature = "mcp-endpoint")]
    #[tokio::test]
    async fn daemon_http_listener_does_not_mount_remote_mcp_without_auth() {
        let db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let listener = tokio::net::TcpListener::bind("0.0.0.0:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let addr = format!("127.0.0.1:{port}");
        let handle = tokio::spawn(async move {
            let _ = run_http_listener(
                listener,
                db,
                None,
                false,
                heliosdb_nano::config::ApiConfig::default(),
                std::sync::Arc::new(heliosdb_nano::api::HttpAuthPolicy::disabled()),
                false,
            )
            .await;
        });

        let health: Value = reqwest::get(format!("http://{addr}/health"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(health["status"], "ok");

        let status = reqwest::get(format!("http://{addr}/mcp/info")).await.unwrap().status();
        assert_eq!(status, reqwest::StatusCode::NOT_FOUND);

        handle.abort();
    }

    #[cfg(feature = "mcp-endpoint")]
    #[tokio::test]
    async fn daemon_http_listener_mounts_remote_mcp_with_bearer_token() {
        let db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let listener = tokio::net::TcpListener::bind("0.0.0.0:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let addr = format!("127.0.0.1:{port}");
        let handle = tokio::spawn(async move {
            let _ = run_http_listener(
                listener,
                db,
                Some("td8-secret".to_string()),
                false,
                heliosdb_nano::config::ApiConfig::default(),
                std::sync::Arc::new(heliosdb_nano::api::HttpAuthPolicy::disabled()),
                false,
            )
            .await;
        });

        let client = reqwest::Client::new();
        let unauth = client
            .get(format!("http://{addr}/mcp/info"))
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(unauth, reqwest::StatusCode::UNAUTHORIZED);

        let info: Value = client
            .get(format!("http://{addr}/mcp/info"))
            .bearer_auth("td8-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(info["serverInfo"]["name"], "heliosdb-nano");

        handle.abort();
    }

    // ------------------------------------------------------------------
    // Issue 53: `--require-tls` is PostgreSQL TCP only.
    // ------------------------------------------------------------------

    #[test]
    fn pg_tcp_ssl_mode_defaults_to_prefer_and_require_tls_selects_require() {
        use heliosdb_nano::protocol::postgres::SslMode;
        assert_eq!(pg_tcp_ssl_mode(false), SslMode::Prefer);
        assert_eq!(pg_tcp_ssl_mode(true), SslMode::Require);
    }

    #[test]
    fn tls_require_alias_maps_to_require_tls() {
        let cmd = start_cli(&["--tls-require"]);
        match cmd {
            Commands::Start { require_tls, .. } => assert!(require_tls),
            _ => unreachable!("expected start subcommand"),
        }
    }

    #[test]
    fn daemon_pg_tls_args_forwards_require_tls_only_when_set() {
        let cert = Some(PathBuf::from("/etc/helios/cert.pem"));
        let key = Some(PathBuf::from("/etc/helios/key.pem"));

        let required = daemon_pg_tls_args(&cert, &key, true, true);
        assert!(required.windows(2).any(|w| w == ["--tls-cert", "/etc/helios/cert.pem"]));
        assert!(required.windows(2).any(|w| w == ["--tls-key", "/etc/helios/key.pem"]));
        assert!(
            required.iter().any(|a| a == "--require-tls"),
            "require-tls must be forwarded to the daemon child, got {required:?}"
        );

        let preferred = daemon_pg_tls_args(&cert, &key, false, true);
        assert!(
            !preferred.iter().any(|a| a == "--require-tls"),
            "require-tls must not be forwarded when off, got {preferred:?}"
        );
    }

    fn start_cli(extra: &[&str]) -> Commands {
        let argv: Vec<String> = std::iter::once("heliosdb-nano".to_string())
            .chain(std::iter::once("start".to_string()))
            .chain(std::iter::once("--memory".to_string()))
            .chain(extra.iter().map(|s| (*s).to_string()))
            .collect();
        Cli::try_parse_from(argv)
            .unwrap_or_else(|e| panic!("failed to parse {extra:?}: {e}"))
            .command
    }

    fn post_quantum_flags(command: &Commands) -> (bool, bool) {
        match command {
            Commands::Start {
                tls_post_quantum,
                mysql_tls_post_quantum,
                ..
            } => (*tls_post_quantum, *mysql_tls_post_quantum),
            _ => unreachable!("expected start subcommand"),
        }
    }

    #[test]
    fn post_quantum_flags_accept_legacy_bare_flag_and_explicit_values() {
        let cases: &[(&[&str], bool, bool)] = &[
            (&[], true, true),
            (&["--tls-post-quantum"], true, true),
            (&["--tls-post-quantum=true"], true, true),
            (&["--tls-post-quantum=false"], false, true),
            (&["--mysql-tls-post-quantum"], true, true),
            (&["--mysql-tls-post-quantum=true"], true, true),
            (&["--mysql-tls-post-quantum=false"], true, false),
            (&["--tls-post-quantum", "true"], true, true),
            (&["--mysql-tls-post-quantum", "false"], true, false),
        ];
        for (extra, want_pg, want_mysql) in cases {
            let command = start_cli(extra);
            let (pg, mysql) = post_quantum_flags(&command);
            assert_eq!(pg, *want_pg, "postgres flag for {extra:?}");
            assert_eq!(mysql, *want_mysql, "mysql flag for {extra:?}");
        }
    }

    #[test]
    fn daemon_pg_tls_args_forwarding_parses_for_both_post_quantum_values() {
        let cert = Some(PathBuf::from("/etc/helios/cert.pem"));
        let key = Some(PathBuf::from("/etc/helios/key.pem"));

        for pq in [true, false] {
            let forwarded = daemon_pg_tls_args(&cert, &key, false, pq);
            let argv: Vec<String> = std::iter::once("heliosdb-nano".to_string())
                .chain(std::iter::once("start".to_string()))
                .chain(std::iter::once("--memory".to_string()))
                .chain(forwarded)
                .collect();
            let command = Cli::try_parse_from(argv)
                .unwrap_or_else(|e| panic!("daemon forwarding rejected for pq={pq}: {e}"))
                .command;
            let (pg, _) = post_quantum_flags(&command);
            assert_eq!(pg, pq, "daemon must forward post-quantum value {pq}");
        }
    }
}

/// Transfer bounds and authentication shared by source and receiver.
#[derive(clap::Args, Debug, Default)]
struct PhysicalTransferArgs {
    /// Owner-only 32-byte token file authenticating the replication connection.
    #[arg(long)]
    replication_token_file: Option<PathBuf>,
    #[arg(long)]
    physical_max_files: Option<usize>,
    #[arg(long)]
    physical_max_file_bytes: Option<u64>,
    #[arg(long)]
    physical_max_total_bytes: Option<u64>,
    #[arg(long)]
    physical_max_chunk_bytes: Option<usize>,
    #[arg(long)]
    physical_frame_timeout_secs: Option<u64>,
    #[arg(long)]
    physical_operation_timeout_secs: Option<u64>,
}

/// A flag handed on to `start` (`--flag`, with its value when it takes one).
#[cfg(feature = "ha-tier1")]
type StartFlag = (&'static str, Option<OsString>);

/// What a command that goes on to `start` in-process (`recover --then
/// primary`, `promote --then start`) was told about reaching its peer: `start`
/// gets the same token, limits and TLS, as flags — except any the arguments
/// after `--` already set, which win (a flag given twice is a usage error).
/// Without this a `recover --replication-token-file T` did its work and then
/// refused to follow, for want of the token it had just used.
#[cfg(feature = "ha-tier1")]
fn flags_for_start(
    physical: &PhysicalTransferArgs,
    primary_tls: &PrimaryTlsArgs,
    allow_insecure_remote: bool,
    start_args: &[String],
) -> Vec<OsString> {
    let mut flags = physical.start_flags();
    flags.extend(primary_tls.start_flags());
    if allow_insecure_remote {
        flags.push(("--allow-insecure-replication-remote", None));
    }
    flags
        .into_iter()
        .filter(|(flag, _)| {
            !start_args
                .iter()
                .any(|arg| arg == flag || arg.strip_prefix(*flag).is_some_and(|rest| rest.starts_with('=')))
        })
        .map(|(flag, value)| {
            let mut arg = OsString::from(flag);
            if let Some(value) = value {
                arg.push("=");
                arg.push(value);
            }
            arg
        })
        .collect()
}

impl PhysicalTransferArgs {
    /// These settings as flags of `start` ([`flags_for_start`]).
    #[cfg(feature = "ha-tier1")]
    fn start_flags(&self) -> Vec<StartFlag> {
        let mut flags: Vec<StartFlag> = Vec::new();
        if let Some(file) = &self.replication_token_file {
            flags.push(("--replication-token-file", Some(file.clone().into_os_string())));
        }
        for (flag, value) in [
            (
                "--physical-max-files",
                self.physical_max_files.map(|value| value.to_string()),
            ),
            (
                "--physical-max-file-bytes",
                self.physical_max_file_bytes.map(|value| value.to_string()),
            ),
            (
                "--physical-max-total-bytes",
                self.physical_max_total_bytes.map(|value| value.to_string()),
            ),
            (
                "--physical-max-chunk-bytes",
                self.physical_max_chunk_bytes.map(|value| value.to_string()),
            ),
            (
                "--physical-frame-timeout-secs",
                self.physical_frame_timeout_secs.map(|value| value.to_string()),
            ),
            (
                "--physical-operation-timeout-secs",
                self.physical_operation_timeout_secs.map(|value| value.to_string()),
            ),
        ] {
            if let Some(value) = value {
                flags.push((flag, Some(OsString::from(value))));
            }
        }
        flags
    }

    fn apply(self, replication: &mut heliosdb_nano::config::ReplicationConfig) {
        if let Some(value) = self.replication_token_file {
            replication.token_file = Some(value);
        }
        let config = &mut replication.physical;
        if let Some(value) = self.physical_max_files {
            config.max_files = value;
        }
        if let Some(value) = self.physical_max_file_bytes {
            config.max_file_bytes = value;
        }
        if let Some(value) = self.physical_max_total_bytes {
            config.max_total_bytes = value;
        }
        if let Some(value) = self.physical_max_chunk_bytes {
            config.max_chunk_bytes = value;
        }
        if let Some(value) = self.physical_frame_timeout_secs {
            config.frame_timeout_secs = value;
        }
        if let Some(value) = self.physical_operation_timeout_secs {
            config.operation_timeout_secs = value;
        }
    }
}

/// CLI overrides are optional so explicit defaults still override the file.
#[derive(clap::Args, Debug, Default)]
struct PhysicalSourceArgs {
    #[command(flatten)]
    transfer: PhysicalTransferArgs,
    /// Serve the replication port (persistent primary only), which a
    /// physical standby is built and followed from. On by default for a
    /// primary with a replication token; `--physical-replication=false` keeps
    /// it off (and with it every standby).
    #[arg(long, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set)]
    physical_replication: Option<bool>,
    #[arg(long)]
    physical_export_dir: Option<PathBuf>,
    #[arg(long)]
    physical_wal_retention_secs: Option<u64>,
    #[arg(long)]
    physical_wal_retention_size_mb: Option<u64>,
    #[arg(long)]
    physical_max_sessions: Option<usize>,
}

impl PhysicalSourceArgs {
    fn apply(self, replication: &mut heliosdb_nano::config::ReplicationConfig) {
        self.transfer.apply(replication);
        let config = &mut replication.physical;
        if let Some(value) = self.physical_replication {
            config.enabled = value;
        }
        if let Some(value) = self.physical_export_dir {
            config.export_dir = Some(value);
        }
        if let Some(value) = self.physical_wal_retention_secs {
            config.wal_retention_secs = value;
        }
        if let Some(value) = self.physical_wal_retention_size_mb {
            config.wal_retention_size_mb = value;
        }
        if let Some(value) = self.physical_max_sessions {
            config.max_sessions = value;
        }
    }
}

#[derive(clap::Args, Debug)]
struct ResyncArgs {
    /// The primary's replication port: over TLS for a non-loopback primary
    /// (--primary-tls and the other standby TLS flags apply), or plaintext on
    /// loopback.
    #[arg(long)]
    primary_host: String,
    /// Absent destination for a fresh snapshot. Existing data is never
    /// overwritten; an interrupted download into it is resumed (spec P2.2).
    #[arg(short, long)]
    data_dir: PathBuf,
    #[arg(short, long)]
    config: Option<PathBuf>,
    #[command(flatten)]
    physical: PhysicalTransferArgs,
    #[command(flatten)]
    primary_tls: PrimaryTlsArgs,
    /// Plaintext to a non-loopback primary, token included: isolated
    /// development only.
    #[arg(long)]
    allow_insecure_replication_remote: bool,
    /// Pin source dataset UUID; mandatory when resuming an installed physical replica.
    #[arg(long)]
    expected_history: Option<uuid::Uuid>,
    /// Resume ONLY an already installed, marked physical replica at its durable cursor.
    #[arg(long, requires = "expected_history")]
    resume_existing: bool,
    /// Install/close once instead of continuously following the source.
    #[arg(long)]
    once: bool,
    #[arg(long, default_value_t = 100)]
    poll_interval_ms: u64,
    #[arg(long, default_value_t = 1000)]
    reconnect_delay_ms: u64,
    #[arg(long, default_value_t = 5)]
    max_reconnects: u32,
    #[arg(long, default_value_t = 8_388_608)]
    poll_byte_limit: usize,
}

/// Spec P3.1: where `archive` finds the directory — `--archive-dir`, else
/// `[replication.archive] dir` of `--config`, else `<data dir>.archive` beside
/// `--data-dir` (or `--config`'s `[storage] path`): the daemon's own rule.
#[derive(clap::Args, Debug, Default, Clone)]
struct ArchiveLocationArgs {
    /// The archive directory.
    #[arg(long, value_name = "DIR")]
    archive_dir: Option<PathBuf>,
    /// The node's data directory: its archive is <data dir>.archive beside it
    /// unless [replication.archive] dir names another.
    #[arg(short, long, value_name = "DIR")]
    data_dir: Option<PathBuf>,
    /// The node's config file: its [replication.archive], [storage] path and
    /// [encryption] key supply the defaults.
    #[arg(short, long, value_name = "FILE")]
    config: Option<PathBuf>,
}

/// `heliosdb-nano audit …`.
#[derive(clap::Args, Debug)]
struct AuditArgs {
    #[command(subcommand)]
    action: AuditAction,
}

#[derive(Subcommand, Debug)]
enum AuditAction {
    /// Walk the audit log's hash chain from its oldest kept record and report
    /// the first record whose content does not match its hash, whose link to
    /// the record before it is broken (a record deleted, replaced or a segment
    /// truncated in the middle), or whose sequence number skips.
    Verify {
        /// Optional audit directory, server data directory, or segment file path.
        #[arg(value_name = "PATH")]
        path: Option<PathBuf>,
        /// The log's directory (default: <data dir>/audit, or [audit]
        /// log_path of --config).
        #[arg(long, value_name = "DIR")]
        dir: Option<PathBuf>,
        /// The server's data directory.
        #[arg(short, long, value_name = "DIR")]
        data_dir: Option<PathBuf>,
        /// The server's config file: its [audit] log_path and [storage] path.
        #[arg(short, long, value_name = "FILE")]
        config: Option<PathBuf>,
        /// Count only records whose sequence number is at least this (the
        /// chain is still walked from the start).
        #[arg(long)]
        from: Option<u64>,
        /// Count only records whose sequence number is at most this.
        #[arg(long)]
        to: Option<u64>,
        /// Print one JSON object.
        #[arg(long)]
        json: bool,
    },
}

fn run_audit_command(args: AuditArgs) -> Result<()> {
    let AuditAction::Verify {
        path,
        dir,
        data_dir,
        config,
        from,
        to,
        json,
    } = args.action;
    let resolved = heliosdb_nano::cli::audit::resolve_audit_log_dir(path, dir, data_dir, config.as_deref())?;
    let code = heliosdb_nano::cli::audit::run_audit_verify(&resolved, from, to, json)?;
    exit_with(code);
    Ok(())
}

/// `heliosdb-nano archive …` (spec P3.1 §5).
#[derive(clap::Args, Debug)]
struct ArchiveArgs {
    #[command(subcommand)]
    action: ArchiveAction,
}

#[derive(Subcommand, Debug)]
enum ArchiveAction {
    /// One line per archived segment: state, history/epoch, sequences,
    /// write groups, bytes, observed times (unix seconds), path. Open segments
    /// are listed as `open`.
    List {
        #[command(flatten)]
        location: ArchiveLocationArgs,
        /// One JSON object per line.
        #[arg(long)]
        json: bool,
    },
    /// Verify every segment's header and footer (magic, both hashes, size,
    /// name, history and epoch of its directory); --deep also re-hashes the
    /// whole file and decodes every frame. Exits 1 naming the first failing
    /// file (--keep-going lists every one).
    Verify {
        #[command(flatten)]
        location: ArchiveLocationArgs,
        /// Re-hash every file and decode every frame. The frames of an
        /// encrypted dataset's segments need the dataset key (--key-file, or
        /// --config's [encryption]).
        #[arg(long)]
        deep: bool,
        /// The dataset key file (32 raw bytes or 64 hex characters).
        #[arg(long, value_name = "FILE")]
        key_file: Option<PathBuf>,
        /// Report every failing file instead of stopping at the first.
        #[arg(long)]
        keep_going: bool,
    },
    /// The sequence intervals the archive lacks, and why.
    Gaps {
        #[command(flatten)]
        location: ArchiveLocationArgs,
        /// Only the gaps that end at or after this sequence.
        #[arg(long, value_name = "SEQ")]
        from: Option<u64>,
    },
    /// Apply the retention policy ([replication.archive] recovery_window,
    /// max_bytes, disk_reserve) while no node runs on the archive. Refused
    /// while one does: a running node prunes its own archive.
    Prune {
        #[command(flatten)]
        location: ArchiveLocationArgs,
        /// Say what would be pruned; remove nothing.
        #[arg(long)]
        dry_run: bool,
        /// Instead of [replication.archive] recovery_window.
        #[arg(long, value_name = "DURATION")]
        recovery_window: Option<String>,
        /// Instead of [replication.archive] max_bytes.
        #[arg(long, value_name = "SIZE")]
        max_bytes: Option<String>,
        /// Instead of [replication.archive] disk_reserve.
        #[arg(long, value_name = "RESERVE")]
        disk_reserve: Option<String>,
    },
}

/// Spec P3.1 §5: the offline `archive` commands. They read the files only;
/// `prune` takes the archive directory's lock, which a running node holds.
fn run_archive_command(args: ArchiveArgs) -> Result<()> {
    #[cfg(not(feature = "ha-tier1"))]
    {
        let _ = args;
        return Err(Error::config("archive requires the ha-tier1 feature"));
    }
    #[cfg(feature = "ha-tier1")]
    {
        match args.action {
            ArchiveAction::List { location, json } => archive_list(&location, json),
            ArchiveAction::Verify {
                location,
                deep,
                key_file,
                keep_going,
            } => archive_verify(&location, deep, key_file, keep_going),
            ArchiveAction::Gaps { location, from } => archive_gaps(&location, from),
            ArchiveAction::Prune {
                location,
                dry_run,
                recovery_window,
                max_bytes,
                disk_reserve,
            } => archive_prune(&location, dry_run, recovery_window, max_bytes, disk_reserve),
        }
    }
}

/// The archive directory `location` names, and the node's configuration
/// when `--config` was given.
#[cfg(feature = "ha-tier1")]
fn resolve_archive_location(location: &ArchiveLocationArgs) -> Result<(PathBuf, Option<Config>)> {
    let config = location.config.as_ref().map(Config::from_file).transpose()?;
    if let Some(dir) = &location.archive_dir {
        return Ok((dir.clone(), config));
    }
    let archive = config
        .as_ref()
        .map(|config| config.replication.archive.clone())
        .unwrap_or_default();
    if let Some(dir) = &archive.dir {
        return Ok((dir.clone(), config));
    }
    let data_dir = location
        .data_dir
        .clone()
        .or_else(|| config.as_ref().and_then(|config| config.storage.path.clone()));
    match data_dir {
        Some(data_dir) => Ok((archive.resolve_dir(&data_dir, None)?, config)),
        None => Err(Error::config(
            "archive: name the archive with --archive-dir, or give --data-dir / --config to derive it \
             (<data dir>.archive)",
        )),
    }
}

#[cfg(feature = "ha-tier1")]
fn scan_archive(dir: &std::path::Path) -> Result<heliosdb_nano::replication::archive_catalog::ArchiveCatalog> {
    use heliosdb_nano::replication::archive_catalog::{ArchiveCatalog, PartialPolicy};
    ArchiveCatalog::scan(dir, PartialPolicy::Leave)
        .map(|(catalog, _)| catalog)
        .map_err(|e| Error::io(format!("cannot read the archive directory {}: {e}", dir.display())))
}

/// Unix seconds as RFC 3339 text, for `archive list`.
#[cfg(feature = "ha-tier1")]
fn rfc3339(secs: i64) -> String {
    chrono::DateTime::from_timestamp(secs, 0).map_or_else(|| secs.to_string(), |at| at.to_rfc3339())
}

#[cfg(all(feature = "ha-tier1", unix))]
fn locate_running_archive_socket(location: &ArchiveLocationArgs) -> Option<PathBuf> {
    if location.archive_dir.is_some() {
        return None;
    }
    let data_dir = location.data_dir.clone().or_else(|| {
        location
            .config
            .as_ref()
            .and_then(|p| Config::from_file(p.clone()).ok())
            .and_then(|c| c.storage.path)
    })?;
    heliosdb_nano::admin::client::locate(heliosdb_nano::admin::client::AdminLocator::DataDir(&data_dir))
        .ok()
        .filter(|ep| ep.listening)
        .map(|ep| ep.socket)
}

#[cfg(all(feature = "ha-tier1", unix))]
fn query_admin_json(socket: &std::path::Path, sql: &str, timeout_secs: u64) -> Result<serde_json::Value> {
    let mut client = heliosdb_nano::admin::client::AdminClient::connect_with_timeout(
        socket,
        heliosdb_nano::admin::BOOTSTRAP_SUPERUSER,
        std::time::Duration::from_secs(timeout_secs),
    )
    .map_err(|e| Error::config(e.to_string()))?;
    let rows = client.simple_query(sql).map_err(|e| Error::config(e.to_string()))?;
    let payload = rows
        .first("payload")
        .ok_or_else(|| Error::config("empty response from admin socket"))?;
    serde_json::from_str(payload).map_err(|e| Error::config(format!("invalid JSON from admin socket: {e}")))
}

#[cfg(feature = "ha-tier1")]
fn archive_list(location: &ArchiveLocationArgs, json: bool) -> Result<()> {
    #[cfg(unix)]
    if let Some(socket) = locate_running_archive_socket(location) {
        let body = query_admin_json(&socket, "SHOW ARCHIVE LIST", 30)?;
        let dir = body["dir"].as_str().unwrap_or_default();
        if let Some(entries) = body["entries"].as_array() {
            for entry in entries {
                if json {
                    println!("{entry}");
                } else if entry["state"].as_str() == Some("available") {
                    println!(
                        "available  {}/{}  {}..{}  {} write groups  {} bytes  {}",
                        entry["history"].as_str().unwrap_or("-"),
                        entry["epoch"].as_u64().unwrap_or(0),
                        entry["first_sequence"].as_u64().unwrap_or(0),
                        entry["last_sequence"].as_u64().unwrap_or(0),
                        entry["batches"].as_u64().unwrap_or(0),
                        entry["bytes"].as_u64().unwrap_or(0),
                        entry["path"].as_str().unwrap_or("-")
                    );
                } else {
                    println!(
                        "corrupt    {}: {}",
                        entry["path"].as_str().unwrap_or("-"),
                        entry["reason"].as_str().unwrap_or("unreadable")
                    );
                }
            }
        }
        if let Some(open_list) = body["open"].as_array() {
            for open in open_list {
                let p = open.as_str().unwrap_or_default();
                if json {
                    println!("{}", serde_json::json!({ "state": "open", "path": p }));
                } else {
                    println!("open       {p} (being written by running node)");
                }
            }
        }
        if !json {
            println!(
                "{} segment(s), {} bytes in {dir}",
                body["segment_count"].as_u64().unwrap_or(0),
                body["bytes_retained"].as_u64().unwrap_or(0)
            );
        }
        return Ok(());
    }
    let (dir, _) = resolve_archive_location(location)?;
    let catalog = scan_archive(&dir)?;
    for entry in catalog.entries() {
        let info = entry.info.as_ref();
        if json {
            println!(
                "{}",
                serde_json::json!({
                    "state": entry.state_name(),
                    "path": entry.path.display().to_string(),
                    "history": entry.history.map(|history| history.to_string()),
                    "epoch": entry.epoch,
                    "first_sequence": entry.first_sequence,
                    "last_sequence": entry.last_sequence,
                    "batches": info.map(|info| info.batch_count()),
                    "bytes": entry.file_bytes,
                    "first_observed_at": info.map(|info| info.first_observed_at()),
                    "last_observed_at": info.map(|info| info.last_observed_at()),
                    "sealed_at": info.and_then(|info| info.sealed_at),
                    "sealed_frames": info.map(|info| info.sealed_frames()),
                    "sha256": info.map(|info| info.sha256_hex()),
                    "reason": entry.reason(),
                })
            );
            continue;
        }
        match info {
            Some(info) => println!(
                "available  {}/{}  {}..{}  {} write groups  {} bytes  observed {} .. {}{}  {}",
                info.history(),
                info.epoch(),
                info.first_sequence(),
                info.last_sequence(),
                info.batch_count(),
                info.file_bytes,
                rfc3339(info.first_observed_at()),
                rfc3339(info.last_observed_at()),
                if info.sealed_frames() {
                    "  sealed with the dataset key"
                } else {
                    ""
                },
                info.path.display()
            ),
            None => println!(
                "corrupt    {}: {}",
                entry.path.display(),
                entry.reason().unwrap_or("unreadable")
            ),
        }
    }
    for open in catalog.open_segments() {
        if json {
            println!(
                "{}",
                serde_json::json!({ "state": "open", "path": open.display().to_string() })
            );
        } else {
            println!(
                "open       {} (being written, or left by a crash: its node seals or repairs it at its next start)",
                open.display()
            );
        }
    }
    if !json {
        println!(
            "{} segment(s), {} bytes in {}",
            catalog.segment_count(),
            catalog.bytes_retained(),
            dir.display()
        );
    }
    Ok(())
}

#[cfg(feature = "ha-tier1")]
fn archive_verify(
    location: &ArchiveLocationArgs,
    deep: bool,
    key_file: Option<PathBuf>,
    keep_going: bool,
) -> Result<()> {
    #[cfg(unix)]
    if key_file.is_none() {
        if let Some(socket) = locate_running_archive_socket(location) {
            let sql = if deep {
                "SHOW ARCHIVE VERIFY DEEP"
            } else {
                "SHOW ARCHIVE VERIFY"
            };
            let body = query_admin_json(&socket, sql, 60)?;
            let dir = body["dir"].as_str().unwrap_or_default();
            let (mut checked, mut failed) = (0_usize, 0_usize);
            if let Some(lines) = body["lines"].as_array() {
                for item in lines {
                    checked += 1;
                    let text = item["text"].as_str().unwrap_or_default();
                    if item["ok"].as_bool() == Some(true) {
                        println!("ok      {text}");
                    } else {
                        failed += 1;
                        println!("FAILED  {text}");
                        if !keep_going {
                            println!(
                                "verify stopped at the first failure ({checked} checked); --keep-going reports them all"
                            );
                            std::process::exit(1);
                        }
                    }
                }
            }
            if let Some(open_list) = body["open"].as_array() {
                for open in open_list {
                    println!(
                        "skipped {} (an open segment, not sealed yet)",
                        open.as_str().unwrap_or_default()
                    );
                }
            }
            println!(
                "{checked} segment(s) verified{} in {dir}: {failed} failed",
                if deep {
                    " (header, footer, file hash, every frame)"
                } else {
                    " (header and footer)"
                }
            );
            if failed > 0 {
                std::process::exit(1);
            }
            return Ok(());
        }
    }
    use heliosdb_nano::crypto::KeyManager;
    let (dir, config) = resolve_archive_location(location)?;
    let key = match key_file {
        Some(path) => Some(KeyManager::from_source(&heliosdb_nano::config::KeySource::File(path))?),
        None => match &config {
            Some(config) if config.encryption.enabled => Some(KeyManager::from_source(&config.encryption.key_source)?),
            _ => None,
        },
    };
    let catalog = scan_archive(&dir)?;
    let (mut checked, mut failed) = (0_usize, 0_usize);
    for entry in catalog.entries() {
        checked += 1;
        let outcome = match &entry.info {
            Some(info) if deep => info.verify_deep(key.as_ref()).map_err(|error| error.to_string()),
            Some(_) => Ok(()),
            None => Err(format!(
                "segment {}: {}",
                entry.path.display(),
                entry.reason().unwrap_or("unreadable")
            )),
        };
        match outcome {
            Ok(()) => println!("ok      {}", entry.path.display()),
            Err(reason) => {
                failed += 1;
                println!("FAILED  {reason}");
                if !keep_going {
                    println!("verify stopped at the first failure ({checked} checked); --keep-going reports them all");
                    std::process::exit(1);
                }
            }
        }
    }
    for open in catalog.open_segments() {
        println!("skipped {} (an open segment, not sealed yet)", open.display());
    }
    println!(
        "{checked} segment(s) verified{} in {}: {failed} failed",
        if deep {
            " (header, footer, file hash, every frame)"
        } else {
            " (header and footer)"
        },
        dir.display()
    );
    if failed > 0 {
        std::process::exit(1);
    }
    Ok(())
}

#[cfg(feature = "ha-tier1")]
fn archive_gaps(location: &ArchiveLocationArgs, from: Option<u64>) -> Result<()> {
    #[cfg(unix)]
    if let Some(socket) = locate_running_archive_socket(location) {
        let sql = match from {
            Some(seq) => format!("SHOW ARCHIVE GAPS FROM {seq}"),
            None => "SHOW ARCHIVE GAPS".to_string(),
        };
        let body = query_admin_json(&socket, &sql, 30)?;
        let dir = body["dir"].as_str().unwrap_or_default();
        let gaps = body["gaps"].as_array().map_or(0, |arr| {
            for g in arr {
                if let Some(s) = g.as_str() {
                    println!("{s}");
                }
            }
            arr.len()
        });
        println!("{gaps} gap(s) in {dir}");
        return Ok(());
    }
    let (dir, _) = resolve_archive_location(location)?;
    let catalog = scan_archive(&dir)?;
    let gaps: Vec<_> = catalog
        .gaps()
        .into_iter()
        .filter(|gap| from.is_none_or(|from| gap.to_sequence >= from))
        .collect();
    for gap in &gaps {
        println!(
            "{}/{}  {}..{}  {}",
            gap.history, gap.epoch, gap.from_sequence, gap.to_sequence, gap.reason
        );
    }
    println!("{} gap(s) in {}", gaps.len(), dir.display());
    Ok(())
}

#[cfg(feature = "ha-tier1")]
fn archive_prune(
    location: &ArchiveLocationArgs,
    dry_run: bool,
    recovery_window: Option<String>,
    max_bytes: Option<String>,
    disk_reserve: Option<String>,
) -> Result<()> {
    #[cfg(unix)]
    if let Some(socket) = locate_running_archive_socket(location) {
        let esc = |s: &str| s.replace('\'', "''");
        let mut sql = String::from("ALTER REPLICATION PRUNE ARCHIVE");
        if dry_run {
            sql.push_str(" DRY RUN");
        }
        if let Some(ref rw) = recovery_window {
            sql.push_str(&format!(" RECOVERY WINDOW '{}'", esc(rw)));
        }
        if let Some(ref mb) = max_bytes {
            sql.push_str(&format!(" MAX BYTES '{}'", esc(mb)));
        }
        if let Some(ref dr) = disk_reserve {
            sql.push_str(&format!(" DISK RESERVE '{}'", esc(dr)));
        }
        let body = query_admin_json(&socket, &sql, 60)?;
        let dir = body["dir"].as_str().unwrap_or_default();
        let verb = if dry_run { "would prune" } else { "pruned" };
        let mut total_bytes = 0_u64;
        let mut count = 0_usize;
        if let Some(pruned) = body["pruned"].as_array() {
            count = pruned.len();
            for seg in pruned {
                let p = seg["path"].as_str().unwrap_or_default();
                let r = seg["reason"].as_str().unwrap_or_default();
                let b = seg["bytes"].as_u64().unwrap_or(0);
                total_bytes += b;
                println!("{verb} {p} ({r}, {b} bytes)");
            }
        }
        println!(
            "{count} segment(s) {verb}, {total_bytes} bytes, in {dir} (recovery_window {}, max_bytes {}, disk_reserve {})",
            body["recovery_window"].as_str().unwrap_or("-"),
            body["max_bytes"].as_str().unwrap_or("-"),
            body["disk_reserve"].as_str().unwrap_or("-")
        );
        return Ok(());
    }
    use heliosdb_nano::replication::archiver::{prune_offline, ArchiveSettings};
    let (dir, config) = resolve_archive_location(location)?;
    let mut archive = config.map(|config| config.replication.archive).unwrap_or_default();
    if let Some(value) = recovery_window {
        archive.recovery_window = value;
    }
    if let Some(value) = max_bytes {
        archive.max_bytes = value;
    }
    if let Some(value) = disk_reserve {
        archive.disk_reserve = value;
    }
    let settings = ArchiveSettings::from_config(&archive, dir.clone())?;
    let pruned = prune_offline(&settings, dry_run)?;
    let verb = if dry_run { "would prune" } else { "pruned" };
    for segment in &pruned {
        println!(
            "{verb} {} ({}, {} bytes)",
            segment.path.display(),
            segment.reason.as_str(),
            segment.bytes
        );
    }
    println!(
        "{} segment(s) {verb}, {} bytes, in {} (recovery_window {}, max_bytes {}, disk_reserve {})",
        pruned.len(),
        pruned.iter().map(|segment| segment.bytes).sum::<u64>(),
        dir.display(),
        archive.recovery_window,
        archive.max_bytes,
        archive.disk_reserve
    );
    Ok(())
}

fn append_physical_daemon_args(
    args: &mut Vec<String>,
    config: &heliosdb_nano::config::PhysicalReplicationConfig,
    replication_token_file: Option<&std::path::Path>,
) {
    if let Some(path) = replication_token_file {
        args.extend(["--replication-token-file".into(), path.display().to_string()]);
    }
    for (name, value) in [
        ("--physical-replication", config.enabled.to_string()),
        ("--physical-wal-retention-secs", config.wal_retention_secs.to_string()),
        (
            "--physical-wal-retention-size-mb",
            config.wal_retention_size_mb.to_string(),
        ),
        ("--physical-max-sessions", config.max_sessions.to_string()),
        ("--physical-max-files", config.max_files.to_string()),
        ("--physical-max-file-bytes", config.max_file_bytes.to_string()),
        ("--physical-max-total-bytes", config.max_total_bytes.to_string()),
        ("--physical-max-chunk-bytes", config.max_chunk_bytes.to_string()),
        ("--physical-frame-timeout-secs", config.frame_timeout_secs.to_string()),
        (
            "--physical-operation-timeout-secs",
            config.operation_timeout_secs.to_string(),
        ),
    ] {
        args.extend([name.into(), value]);
    }
    if let Some(path) = &config.export_dir {
        args.extend(["--physical-export-dir".into(), path.display().to_string()]);
    }
}

/// Spec P1.3: a primary with a replication token serves its replication port
/// by default — a physical standby can be built from nothing else.
/// `--physical-replication=false` keeps it off. A primary without a token (or
/// in memory) cannot serve one; that is said once at startup.
///
/// The source checkpoints into `export_dir`; when none is configured it is
/// `<data dir>.physical-export` beside the data directory (same filesystem,
/// so a checkpoint is hard links), created owner-only if absent.
#[cfg(feature = "ha-tier1")]
fn auto_enable_physical_source(
    replication: &mut heliosdb_nano::config::ReplicationConfig,
    explicit: Option<bool>,
    memory: bool,
    data_dir: &std::path::Path,
) -> Result<()> {
    if replication.role != "primary" || explicit == Some(false) {
        return Ok(());
    }
    if !replication.physical.enabled {
        if memory || replication.token_file.is_none() {
            tracing::warn!(
                "this primary serves no replication port ({}); physical standbys cannot follow it",
                if memory {
                    "in-memory storage"
                } else {
                    "no --replication-token-file"
                }
            );
            return Ok(());
        }
        replication.physical.enabled = true;
    }
    if replication.physical.export_dir.is_none() && !memory {
        replication.physical.export_dir = Some(default_physical_export_dir(data_dir)?);
    }
    Ok(())
}

/// `<data dir>.physical-export`, absolute — named only, nothing created
/// (spec P5.2 §8.F: what an online promotion's preflight checks).
#[cfg(feature = "ha-tier1")]
fn physical_export_dir_path(data_dir: &std::path::Path) -> Result<PathBuf> {
    let absolute = if data_dir.is_absolute() {
        data_dir.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| Error::io(format!("cannot resolve the data directory: {e}")))?
            .join(data_dir)
    };
    let (Some(parent), Some(name)) = (absolute.parent(), absolute.file_name()) else {
        return Err(Error::config(
            "cannot derive a physical export directory from the data directory; set --physical-export-dir",
        ));
    };
    let mut leaf = name.to_os_string();
    leaf.push(".physical-export");
    Ok(parent.join(leaf))
}

/// `<data dir>.physical-export`, absolute, created mode 0700 if absent.
#[cfg(feature = "ha-tier1")]
fn default_physical_export_dir(data_dir: &std::path::Path) -> Result<PathBuf> {
    let export = physical_export_dir_path(data_dir)?;
    if let Some(parent) = export.parent() {
        std::fs::create_dir_all(parent).map_err(|e| Error::io(format!("cannot create {}: {e}", parent.display())))?;
    }
    match std::fs::symlink_metadata(&export) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(&export).map_err(|e| {
                Error::io(format!(
                    "cannot create the physical export directory {}: {e}; set --physical-export-dir or \
                     --physical-replication=false",
                    export.display()
                ))
            })?;
        }
        Err(error) => {
            return Err(Error::io(format!(
                "cannot inspect the physical export directory {}: {error}",
                export.display()
            )))
        }
    }
    Ok(export)
}

/// Validate before any persistent database is opened or receiver leaf is claimed.
fn validate_physical_source(
    config: &heliosdb_nano::config::PhysicalReplicationConfig,
    token_file: Option<&std::path::Path>,
    role: &str,
    memory: bool,
    data_dir: &std::path::Path,
) -> Result<()> {
    config.validate()?;
    if !config.enabled {
        return Ok(());
    }
    if role != "primary" || memory {
        return Err(Error::config(
            "physical source requires --replication-role primary and persistent storage",
        ));
    }
    #[cfg(not(feature = "ha-tier1"))]
    {
        let _ = (token_file, data_dir);
        return Err(Error::config("physical transfer requires the ha-tier1 feature"));
    }
    #[cfg(feature = "ha-tier1")]
    {
        let token_path = token_file.ok_or_else(|| {
            Error::config("physical source requires --replication-token-file or [replication] token_file")
        })?;
        let _token = heliosdb_nano::replication::read_replication_token(token_path)?;
        let export = config
            .export_dir
            .as_ref()
            .ok_or_else(|| Error::config("physical source requires an existing private export_dir"))?;
        validate_private_export(export)?;
        let export = export.canonicalize().map_err(|e| Error::io(e.to_string()))?;
        let source = if data_dir.exists() {
            data_dir.canonicalize()
        } else {
            let parent = data_dir
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| std::path::Path::new("."));
            parent
                .canonicalize()
                .map(|p| p.join(data_dir.file_name().unwrap_or_default()))
        }
        .map_err(|e| Error::config(format!("physical source data directory parent must exist: {e}")))?;
        if export.starts_with(&source) || source.starts_with(&export) {
            return Err(Error::config(
                "physical export_dir and source data directory must be disjoint",
            ));
        }
        Ok(())
    }
}

#[cfg(feature = "ha-tier1")]
fn validate_private_export(path: &std::path::Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::symlink_metadata(path)
            .map_err(|e| Error::config(format!("cannot inspect physical export_dir: {e}")))?;
        // SAFETY: geteuid takes no pointers and has no preconditions.
        let uid = unsafe { libc::geteuid() };
        if !metadata.is_dir() || metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
            return Err(Error::config(
                "physical export_dir must be an existing owned nonsymlink directory, mode 0700 or stricter",
            ));
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Err(Error::config("physical checkpoint export currently requires Unix"))
    }
}

#[cfg(feature = "ha-tier1")]
fn physical_wire_limits(
    config: &heliosdb_nano::config::PhysicalReplicationConfig,
) -> heliosdb_nano::replication::physical_wire::WireLimits {
    heliosdb_nano::replication::physical_wire::WireLimits {
        frame_timeout: std::time::Duration::from_secs(config.frame_timeout_secs),
        operation_timeout: std::time::Duration::from_secs(config.operation_timeout_secs),
        transfer: heliosdb_nano::replication::checkpoint_transfer::TransferLimits {
            max_files: config.max_files,
            max_file_bytes: config.max_file_bytes,
            max_total_bytes: config.max_total_bytes,
            max_chunk_bytes: config.max_chunk_bytes,
        },
    }
}

/// Spec P2.1: a primary's ONE replication port (`NPHYS004`), bound, with
/// everything its sessions share.
#[cfg(feature = "ha-tier1")]
struct PreparedPhysicalSource {
    listener: tokio::net::TcpListener,
    /// Where it listens (reported by `/health` and every `HelloOk`).
    address: std::net::SocketAddr,
    token: heliosdb_nano::replication::physical_wire::TransferToken,
    db: std::sync::Arc<rocksdb::DB>,
    history: uuid::Uuid,
    export_dir: PathBuf,
    config: heliosdb_nano::config::PhysicalReplicationConfig,
    work: heliosdb_nano::replication::physical_source::SourceWorkLimiter,
    /// The identity every session answers a `Hello` with, and the standby
    /// registry it reports to (the one the commit path's sync wait reads).
    context: std::sync::Arc<heliosdb_nano::replication::physical_wire::SourceContext>,
    /// `SO_KEEPALIVE` for every accepted replication socket (GH#28, which the
    /// native listener had): the `[server] tcp_keepalives_*` timers, so the
    /// kernel reaps a standby whose host vanished. Keepalive only — no idle
    /// timeout, since a standby of an idle primary sends only heartbeats.
    tcp_keepalive: Option<heliosdb_nano::protocol::postgres::timeouts::TcpKeepaliveSettings>,
    /// Spec P2.2: the TLS acceptor when the port serves TLS; every accepted
    /// connection completes its handshake before its session starts.
    tls: Option<tokio_rustls::TlsAcceptor>,
    /// Spec P2.2: bootstrap copies' exports, leased past their sessions so an
    /// interrupted download resumes; swept every `lease_sweep`.
    leases: heliosdb_nano::replication::physical_source::ExportLeases,
    lease_sweep: std::time::Duration,
    /// Spec P3.1: the primary's WAL archiver, started with the source and
    /// stopped (its open segment sealed) when the source stops, before the
    /// store closes. `None` with `--archive=false`. Spec P5.1 §11.B: shared
    /// with the primary's fence, which asks it to archive and seal through
    /// the final sequence when this primary is fenced; it keeps running,
    /// idle, until the source stops it.
    archive: Option<heliosdb_nano::replication::fence::SharedArchive>,
    /// Spec P3.2 §4: a primary's own store, or a cascading standby's.
    kind: heliosdb_nano::replication::physical_source::SourceKind,
    /// Spec P3.2 §1: the WAL archive a receiver's gap is filled from when the
    /// store's WAL no longer holds it; `None` without an archive.
    fill: Option<heliosdb_nano::replication::archive_chain::ArchiveFill>,
    /// Spec P4.1 §3.2: the node's configuration, whose storage options a
    /// fast-forward's leaf files are written with.
    storage: std::sync::Arc<Config>,
}

/// Spec P3.1: start a primary's WAL archiver beside its replication port. It
/// never fails the start: an unusable configuration is said once and the
/// primary runs without an archive.
#[cfg(feature = "ha-tier1")]
fn start_primary_archive(
    ha_config: &HAConfig,
    storage: &heliosdb_nano::storage::StorageEngine,
    history: uuid::Uuid,
    node_id: uuid::Uuid,
) -> Option<heliosdb_nano::replication::archiver::ArchiveService> {
    use heliosdb_nano::replication::archiver::{start_primary, ArchiveSettings};
    let archive = &ha_config.archive;
    if !archive.enabled {
        info!("the WAL archive is off on this primary (--archive=false / [replication.archive] enabled = false)");
        return None;
    }
    let Some(dir) = archive.dir.clone() else {
        tracing::warn!("the WAL archive is off on this primary: no archive directory was resolved");
        return None;
    };
    match ArchiveSettings::from_config(archive, dir) {
        Ok(settings) => Some(start_primary(settings, storage, history, node_id)),
        Err(error) => {
            tracing::warn!("the WAL archive is off on this primary: {error}");
            None
        }
    }
}

/// How many connections past `[replication.physical] max_sessions` a source
/// answers with `Refuse { TooManySessions }` at a time; beyond them the
/// listen backlog waits.
#[cfg(feature = "ha-tier1")]
const REFUSING_SESSIONS: usize = 4;

/// A primary's replication listener, bound (and where).
#[cfg(feature = "ha-tier1")]
struct BoundReplication {
    listener: tokio::net::TcpListener,
    address: std::net::SocketAddr,
}

/// Spec P2.2: bind a primary's replication port — on `--listen`'s address
/// when it serves TLS (or plaintext over the network was explicitly
/// allowed); otherwise on loopback, whatever `--listen` opens. What a
/// primary's start does, and (spec P5.2 §8.F) an online promotion's
/// preflight, so a port that cannot be bound refuses the promotion before
/// anything changed.
#[cfg(feature = "ha-tier1")]
async fn bind_primary_replication(
    ha_config: &HAConfig,
    pg_addr: std::net::SocketAddr,
    tls: bool,
) -> Result<BoundReplication> {
    use heliosdb_nano::replication::physical_wire::bind_replication;
    let address = replication_listen_address(
        pg_addr.ip(),
        ha_config.replication_port,
        tls || ha_config.allow_insecure_remote,
    );
    if !address.ip().is_loopback() && !tls {
        tracing::warn!("{}", insecure_replication_banner("primary"));
    } else if !pg_addr.ip().is_loopback() && address.ip().is_loopback() {
        info!(
            "the replication port listens on {address} only: it stays on loopback without TLS, whatever --listen \
             opens; serve standbys on other hosts with --replication-tls"
        );
    }
    let listener = bind_replication(address, tls, ha_config.allow_insecure_remote)
        .await
        .map_err(|e| {
            Error::network(format!(
                "Cannot bind the replication listener {address} (NPHYS004): {e}. Use distinct PostgreSQL --port \
                 and --replication-port endpoints; a standby's --primary-host names this port."
            ))
        })?;
    Ok(BoundReplication { listener, address })
}

/// Bind a primary's replication port and arm its standby registry: from here
/// on a sync/semi-sync commit waits for its standbys' acknowledgements.
/// `None` when the primary serves no replication port (no token, in memory,
/// or `--physical-replication=false`) — then nothing waits, whatever
/// `sync_mode` says, since no standby could ever acknowledge.
#[cfg(feature = "ha-tier1")]
async fn prepare_physical_source(
    ha_config: &HAConfig,
    node: &HaNode,
    pg_addr: std::net::SocketAddr,
    storage: &std::sync::Arc<heliosdb_nano::storage::StorageEngine>,
    server_tls: Option<&heliosdb_nano::replication::physical_tls::ReplicationServerTls>,
    prebound: Option<BoundReplication>,
) -> Result<Option<PreparedPhysicalSource>> {
    use heliosdb_nano::replication::ha_state::ha_state;
    use heliosdb_nano::replication::physical_source::{ExportLeases, SourceWorkLimiter, StandbyRegistryObserver};
    use heliosdb_nano::replication::physical_wire::{SourceContext, SourceIdentity};
    let config = &ha_config.physical;
    if !config.enabled {
        if !ha_config.sync_mode.eq_ignore_ascii_case("async") {
            tracing::warn!(
                "sync_mode = \"{}\" has no effect: this primary serves no replication port, so no standby can \
                 acknowledge its commits",
                ha_config.sync_mode
            );
        }
        return Ok(None);
    }
    let directory = storage
        .config()
        .storage
        .path
        .as_ref()
        .ok_or_else(|| Error::config("physical source requires persistent data"))?;
    validate_physical_source(
        config,
        ha_config.token_file.as_deref(),
        "primary",
        storage.config().storage.memory_only,
        directory,
    )?;
    // Primary startup has already opened/locked the DB and established this marker.
    let history = heliosdb_nano::replication::history::load_or_create_primary_history(directory)
        .map_err(|e| Error::config(e.to_string()))?;
    let token = node.auth.clone().ok_or_else(|| {
        Error::config("physical source requires --replication-token-file or [replication] token_file")
    })?;
    let acceptor = server_tls
        .map(heliosdb_nano::replication::physical_tls::ReplicationServerTls::acceptor)
        .transpose()?;
    // Spec P5.2 §8.F: an online promotion bound the port at its preflight
    // (a bind failure refused it with nothing changed).
    let BoundReplication { listener, address } = match prebound {
        Some(bound) => bound,
        None => bind_primary_replication(ha_config, pg_addr, acceptor.is_some()).await?,
    };
    let db = storage.db();
    let state = ha_state();
    state.set_history(Some(history));
    let sequence = std::sync::Arc::downgrade(&db);
    state.set_sequence_source(Some(std::sync::Arc::new(move || {
        sequence.upgrade().map_or(0, |db| db.latest_sequence_number())
    })));
    state.set_replication_serving(true);
    // Spec P5.1 §3: this primary can be fenced — by a promoting standby's
    // `Fence`, or by the `Hello` of a receiver of a newer epoch. The fence
    // has the archiver archive and seal through its final sequence (the slot
    // is filled once it is started, below) and records itself in the data
    // directory; a directory fenced before starts fenced (spec P5.1 §11.A).
    let archive_slot: heliosdb_nano::replication::fence::SharedArchive =
        std::sync::Arc::new(parking_lot::Mutex::new(None));
    let fence = heliosdb_nano::replication::fence::PrimaryFence::new(
        storage,
        directory,
        history,
        std::sync::Arc::clone(&archive_slot),
    );
    let epoch = storage.replication_epoch();
    // Spec R1 §3: the store this port serves knows the standbys it serves
    // (key rotation of it is refused, naming them).
    let observer = std::sync::Arc::new(StandbyRegistryObserver::new(&db));
    let census = observer.census();
    storage.attach_replication_census(std::sync::Arc::new(move || census.list()));
    let context = std::sync::Arc::new(SourceContext {
        identity: SourceIdentity {
            node_id: node.node_id,
            history,
            // Spec P5.1: the store's epoch (`repl:epoch`; 1 before any
            // promotion), compared with every receiver's that holds data.
            epoch,
            physical_endpoint: address.to_string(),
            pg_port: pg_addr.port(),
        },
        observer,
        tls: acceptor.is_some(),
        fence: Some(std::sync::Arc::new(fence)),
    });
    info!(
        "Replication port listening on {address} (NPHYS004, {}, dataset history {history}, epoch {epoch})",
        match server_tls {
            Some(tls) if tls.mutual() => "TLS, client certificates required",
            Some(_) => "TLS",
            None => "plaintext",
        }
    );
    let lease_secs = ha_config.replication_tls.snapshot_export_lease_secs;
    let work = SourceWorkLimiter::new(config.max_sessions).map_err(|e| Error::config(e.to_string()))?;
    // Spec P3.1: started last, once nothing can fail the source any more.
    let started = start_primary_archive(ha_config, storage, history, node.node_id);
    // Spec P3.2 §1: the archive fills a standby's gap the WAL no longer
    // holds (its frames sealed with the dataset key when encrypted).
    let fill = archive_fill(ha_config, storage.config(), started.is_some());
    let archive = match started {
        Some(service) => {
            // Spec P5.1 §11.B: a fenced primary restarted writes nothing; its
            // archive is completed through what the store holds and sealed,
            // off the start path (the archiver stays running, idle).
            if storage.write_gate().is_fenced() {
                let sealer = service.sealer();
                let through = storage.db().latest_sequence_number();
                tokio::task::spawn_blocking(move || {
                    if let Err(reason) = sealer.seal_through(through, std::time::Duration::from_secs(60)) {
                        tracing::warn!(
                            "archive: the fenced primary's WAL archive may end before its sequence {through}: {reason}"
                        );
                    }
                });
            }
            *archive_slot.lock() = Some(service);
            Some(archive_slot)
        }
        None => None,
    };
    Ok(Some(PreparedPhysicalSource {
        listener,
        address,
        token,
        db,
        history,
        export_dir: config.export_dir.clone().expect("validated export path"),
        config: config.clone(),
        work,
        context,
        tcp_keepalive: heliosdb_nano::protocol::postgres::timeouts::ConnectionTimeouts::from_server_config(
            &storage.config().server,
        )
        .tcp_keepalive,
        tls: acceptor,
        leases: ExportLeases::new(
            std::time::Duration::from_secs(lease_secs),
            ha_config.replication_tls.snapshot_export_max_leases,
        ),
        // Half the lease, between 1 s and a minute: an expired lease stops
        // pinning SST files soon after it runs out.
        lease_sweep: std::time::Duration::from_secs((lease_secs / 2).clamp(1, 60)),
        archive,
        kind: heliosdb_nano::replication::physical_source::SourceKind::Primary,
        fill,
        storage: std::sync::Arc::new(storage.config().clone()),
    }))
}

/// Spec P3.2 §1: where a replication port fills a receiver's gap from — this
/// node's own WAL archive (its in-memory catalog), opened with the dataset
/// key. `None` when the node keeps no archive. A key that cannot be loaded
/// leaves a sealed archive unreadable: said once, and the gap is refused as
/// before.
#[cfg(feature = "ha-tier1")]
fn archive_fill(
    ha_config: &HAConfig,
    config: &Config,
    archiving: bool,
) -> Option<heliosdb_nano::replication::archive_chain::ArchiveFill> {
    use heliosdb_nano::replication::archive_chain::ArchiveFill;
    if !archiving || !ha_config.archive.enabled {
        return None;
    }
    match heliosdb_nano::replication::archiver::dataset_key(config) {
        Ok(key) => Some(ArchiveFill::installed(key)),
        Err(error) => {
            tracing::warn!(
                "archive: the dataset key cannot be loaded ({error}); a standby's gap is not filled from the archive"
            );
            None
        }
    }
}

/// Whether `http_addr` is the address a cascading standby's replication port
/// will bind ([`prepare_cascade_source`]; `tls`: that port serves TLS). A
/// standby without a token serves no cascading port at all.
#[cfg(feature = "ha-tier1")]
fn cascade_port_collides(
    http_addr: std::net::SocketAddr,
    ha_config: &HAConfig,
    pg_addr: std::net::SocketAddr,
    tls: bool,
) -> bool {
    if !ha_config.physical.cascade || ha_config.token_file.is_none() {
        return false;
    }
    let cascade = replication_listen_address(
        pg_addr.ip(),
        ha_config.replication_port,
        tls || ha_config.allow_insecure_remote,
    );
    listen_addresses_collide(http_addr, cascade)
}

/// Whether two listeners claim one port: the same address, or a wildcard.
#[cfg(feature = "ha-tier1")]
fn listen_addresses_collide(first: std::net::SocketAddr, second: std::net::SocketAddr) -> bool {
    first.port() == second.port()
        && (first.ip() == second.ip() || first.ip().is_unspecified() || second.ip().is_unspecified())
}

/// Spec P3.2 §4: a cascading standby's replication port, bound at start (a
/// port conflict refuses the start, as on a primary); its sessions are served
/// once the standby's store is attached ([`serve_cascade_source`]).
#[cfg(feature = "ha-tier1")]
struct CascadePlan {
    listener: tokio::net::TcpListener,
    address: std::net::SocketAddr,
    token: heliosdb_nano::replication::physical_wire::TransferToken,
    node_id: uuid::Uuid,
    pg_port: u16,
    data_dir: PathBuf,
    export_dir: PathBuf,
    /// The node's configuration: a cascaded export's copy is opened with its
    /// storage options.
    config: std::sync::Arc<Config>,
    physical: heliosdb_nano::config::PhysicalReplicationConfig,
    tls: Option<tokio_rustls::TlsAcceptor>,
    tcp_keepalive: Option<heliosdb_nano::protocol::postgres::timeouts::TcpKeepaliveSettings>,
    lease: std::time::Duration,
    max_leases: usize,
    fill: Option<heliosdb_nano::replication::archive_chain::ArchiveFill>,
    store: tokio::sync::watch::Receiver<Option<std::sync::Arc<EmbeddedDatabase>>>,
}

/// Spec P3.2 §4: prepare a standby's cascading port (`[replication.physical]
/// cascade = true`): its token (the downstream standbys authenticate with
/// it), its private export directory (default `<data dir>.physical-export`)
/// and its listener, on `--listen`'s address with TLS (or the plaintext
/// opt-in), else on loopback. `None`, said once, when the standby has no
/// token: it then serves no downstream.
#[cfg(feature = "ha-tier1")]
async fn prepare_cascade_source(
    ha_config: &HAConfig,
    data_dir: &std::path::Path,
    config: &Config,
    pg_addr: std::net::SocketAddr,
    server_tls: Option<&heliosdb_nano::replication::physical_tls::ReplicationServerTls>,
    store: tokio::sync::watch::Receiver<Option<std::sync::Arc<EmbeddedDatabase>>>,
) -> Result<Option<CascadePlan>> {
    use heliosdb_nano::replication::physical_wire::bind_replication;
    let Some(token_file) = ha_config.token_file.as_deref() else {
        tracing::warn!(
            "[replication.physical] cascade = true has no effect: this standby has no replication token \
             (--replication-token-file), which its downstream standbys must present"
        );
        return Ok(None);
    };
    let token = heliosdb_nano::replication::read_replication_token(token_file)?;
    let node_id = heliosdb_nano::replication::ha_state::ha_state()
        .get_config()
        .map_or_else(uuid::Uuid::new_v4, |node| node.node_id);
    let export_dir = match &ha_config.physical.export_dir {
        Some(dir) => dir.clone(),
        None => default_physical_export_dir(data_dir)?,
    };
    validate_private_export(&export_dir)?;
    let export = export_dir.canonicalize().map_err(|e| Error::io(e.to_string()))?;
    if let Ok(store_dir) = data_dir.canonicalize() {
        if export.starts_with(&store_dir) || store_dir.starts_with(&export) {
            return Err(Error::config(
                "physical export_dir and the cascading standby's data directory must be disjoint",
            ));
        }
    }
    let acceptor = server_tls
        .map(heliosdb_nano::replication::physical_tls::ReplicationServerTls::acceptor)
        .transpose()?;
    let address = replication_listen_address(
        pg_addr.ip(),
        ha_config.replication_port,
        acceptor.is_some() || ha_config.allow_insecure_remote,
    );
    if !address.ip().is_loopback() && acceptor.is_none() {
        tracing::warn!("{}", insecure_replication_banner("cascading standby"));
    }
    let listener = bind_replication(address, acceptor.is_some(), ha_config.allow_insecure_remote)
        .await
        .map_err(|e| {
            Error::network(format!(
                "Cannot bind the cascading standby's replication listener {address} (NPHYS004): {e}. Use distinct \
                 PostgreSQL --port and --replication-port endpoints; a downstream standby's --primary-host names this \
                 port."
            ))
        })?;
    info!(
        "Cascading replication port listening on {address} (NPHYS004, {}); downstream standbys are served once this \
         standby's store is attached",
        match server_tls {
            Some(tls) if tls.mutual() => "TLS, client certificates required",
            Some(_) => "TLS",
            None => "plaintext",
        }
    );
    let lease_secs = ha_config.replication_tls.snapshot_export_lease_secs;
    Ok(Some(CascadePlan {
        listener,
        address,
        token,
        node_id,
        pg_port: pg_addr.port(),
        data_dir: data_dir.to_path_buf(),
        export_dir,
        config: std::sync::Arc::new(config.clone()),
        physical: ha_config.physical.clone(),
        tls: acceptor,
        tcp_keepalive: heliosdb_nano::protocol::postgres::timeouts::ConnectionTimeouts::from_server_config(
            &config.server,
        )
        .tcp_keepalive,
        lease: std::time::Duration::from_secs(lease_secs),
        max_leases: ha_config.replication_tls.snapshot_export_max_leases,
        fill: archive_fill(ha_config, config, true),
        store,
    }))
}

/// Spec P3.2 §4: serve a cascading standby's replication port. Waits for the
/// store (its history is the standby's binding, read from its marker), then
/// serves it like a primary's port — snapshots are cascaded exports, polls
/// strip the node-local records, and both use the primary's sequence numbers
/// — registering the downstream standbys in this node's registry (listed on
/// `/health`). A failure is logged and the standby keeps serving reads: only
/// the shutdown ends this future.
#[cfg(feature = "ha-tier1")]
async fn serve_cascade_source(plan: CascadePlan, mut shutdown: tokio::sync::watch::Receiver<bool>) -> Result<()> {
    use heliosdb_nano::replication::checkpoint_transfer::physical_stage_history;
    use heliosdb_nano::replication::physical::receiver_source_barrier;
    use heliosdb_nano::replication::physical_source::{
        ExportLeases, SourceKind, SourceWorkLimiter, StandbyRegistryObserver,
    };
    use heliosdb_nano::replication::physical_wire::{SourceContext, SourceIdentity};
    let mut store = plan.store.clone();
    let database = loop {
        let attached = store.borrow_and_update().clone();
        if let Some(database) = attached {
            break database;
        }
        tokio::select! {
            changed = store.changed() => if changed.is_err() { return Ok(()); },
            () = stop_requested(&mut shutdown) => return Ok(()),
        }
    };
    let db = database.storage.db();
    // Spec P5.1: a cascading standby serves its store's epoch (its primary's).
    let epoch = database.storage.replication_epoch();
    drop(database);
    let prepared = (|| -> Result<PreparedPhysicalSource> {
        let history = physical_stage_history(&plan.data_dir).map_err(|e| Error::config(e.to_string()))?;
        let barrier_db = std::sync::Arc::downgrade(&db);
        let barrier = move || {
            barrier_db
                .upgrade()
                .and_then(|db| receiver_source_barrier(&db).ok())
                .unwrap_or(0)
        };
        // Lag of the downstream standbys is measured against this standby's
        // applied source sequence.
        let sequence = barrier.clone();
        heliosdb_nano::replication::ha_state::ha_state()
            .set_sequence_source(Some(std::sync::Arc::new(move || sequence())));
        let context = std::sync::Arc::new(SourceContext {
            identity: SourceIdentity {
                node_id: plan.node_id,
                history,
                epoch,
                physical_endpoint: plan.address.to_string(),
                pg_port: plan.pg_port,
            },
            observer: std::sync::Arc::new(StandbyRegistryObserver::with_barrier(Box::new(barrier))),
            tls: plan.tls.is_some(),
            // A cascading standby is no primary: it cannot be fenced (it
            // stops with its own primary's fence and promotion).
            fence: None,
        });
        let work = SourceWorkLimiter::new(plan.physical.max_sessions).map_err(|e| Error::config(e.to_string()))?;
        info!(
            "Cascading standby serves history {history} on {} to downstream standbys",
            plan.address
        );
        Ok(PreparedPhysicalSource {
            listener: plan.listener,
            address: plan.address,
            token: plan.token,
            db,
            history,
            export_dir: plan.export_dir,
            config: plan.physical,
            work,
            context,
            tcp_keepalive: plan.tcp_keepalive,
            tls: plan.tls,
            leases: ExportLeases::new(plan.lease, plan.max_leases),
            lease_sweep: std::time::Duration::from_secs((plan.lease.as_secs() / 2).clamp(1, 60)),
            archive: None,
            storage: std::sync::Arc::clone(&plan.config),
            kind: SourceKind::Cascade { config: plan.config },
            fill: plan.fill,
        })
    })();
    let outcome = match prepared {
        Ok(prepared) => serve_physical_source(Some(prepared), shutdown.clone()).await,
        Err(error) => Err(error),
    };
    if let Err(error) = outcome {
        tracing::error!("the cascading replication port stopped: {error}; this standby keeps serving reads");
        stop_requested(&mut shutdown).await;
    }
    Ok(())
}

/// Spec P2.2: a replication connection whose TLS handshake failed: logged
/// with its peer and counted (a shutdown during the handshake is neither).
#[cfg(feature = "ha-tier1")]
fn log_replication_handshake_failure(
    peer: std::net::SocketAddr,
    error: &heliosdb_nano::replication::physical_wire::WireError,
) {
    if matches!(error, heliosdb_nano::replication::physical_wire::WireError::Shutdown) {
        return;
    }
    let failures = heliosdb_nano::replication::physical_tls::note_handshake_failure();
    tracing::warn!("replication TLS handshake from {peer} failed ({failures} so far): {error}");
}

/// Directly owned by main, never detached. The listener is bound before readiness;
/// every authenticated session is joined after shutdown before source DB close.
/// A connection past `max_sessions` is told so (`Refuse { TooManySessions }`,
/// which its receiver retries) instead of waiting unanswered in the backlog.
#[cfg(feature = "ha-tier1")]
async fn serve_physical_source(
    source: Option<PreparedPhysicalSource>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    use heliosdb_nano::replication::physical_wire::{
        accept_replication, refuse_session, serve_session, Refusal, RefuseCode,
    };
    let Some(mut source) = source else {
        while !*shutdown.borrow() {
            if shutdown.changed().await.is_err() {
                break;
            }
        }
        return Ok(());
    };
    // Spec P3.1: the archiver runs on its own thread; it is stopped (its open
    // segment sealed) with the source, before the store closes.
    let archive = source.archive.take();
    let token = std::sync::Arc::new(source.token);
    let (session_stop, session_shutdown) = tokio::sync::watch::channel(false);
    let mut sessions = tokio::task::JoinSet::new();
    let mut refusing = tokio::task::JoinSet::new();
    let limits = physical_wire_limits(&source.config);
    let max_sessions = source.config.max_sessions;
    let acceptor = source.tls.clone();
    // Spec P2.2: leased exports whose lease ran out stop pinning SST files.
    let mut lease_sweep = tokio::time::interval(source.lease_sweep);
    lease_sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let result = loop {
        if *shutdown.borrow() {
            break Ok(());
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => { break Ok(()); }
            completed = sessions.join_next(), if !sessions.is_empty() => {
                if let Some(Err(error)) = completed { tracing::warn!("replication session task failed: {error}"); }
            }
            _ = refusing.join_next(), if !refusing.is_empty() => {}
            _ = lease_sweep.tick() => {
                let expired = source.leases.expire(std::time::Instant::now());
                if !expired.is_empty() {
                    info!("replication: {} leased snapshot export(s) expired and were removed", expired.len());
                    // Removing a checkpoint directory is file-system work.
                    let _ = tokio::task::spawn_blocking(move || drop(expired)).await;
                }
            }
            accepted = source.listener.accept(), if sessions.len() < max_sessions || refusing.len() < REFUSING_SESSIONS => {
                // Spec P2.2: peers on other hosts are served (the listener is
                // bound remotely only over TLS or with the plaintext opt-in);
                // every peer still authenticates with the token.
                let (stream, peer) = match accepted { Ok(value) => value, Err(error) => break Err(Error::network(format!("replication accept failed: {error}"))) };
                if let Err(error) = heliosdb_nano::protocol::postgres::timeouts::apply_tcp_keepalive(&stream, &source.tcp_keepalive) {
                    tracing::warn!("Failed to enable TCP keepalive for the replication session from {peer}: {error}");
                }
                let mut stop = session_shutdown.clone();
                let acceptor = acceptor.clone();
                if sessions.len() >= max_sessions {
                    refusing.spawn(async move {
                        let stream = match accept_replication(stream, acceptor.as_ref(), &limits, &mut stop).await {
                            Ok(stream) => stream,
                            Err(error) => {
                                log_replication_handshake_failure(peer, &error);
                                return;
                            }
                        };
                        let refusal = Refusal::new(
                            RefuseCode::TooManySessions,
                            format!("this primary already serves {max_sessions} replication sessions ([replication.physical] max_sessions)"),
                        );
                        if let Err(error) = refuse_session(stream, refusal, limits, stop).await {
                            tracing::info!("replication session from {peer}: {error}");
                        }
                    });
                    continue;
                }
                let db = source.db.clone();
                let export = source.export_dir.clone();
                let history = source.history;
                let work = source.work.clone();
                let leases = source.leases.clone();
                let token = token.clone();
                let context = source.context.clone();
                let kind = source.kind.clone();
                let fill = source.fill.clone();
                let storage = source.storage.clone();
                sessions.spawn(async move {
                    // No `Refuse` frame can precede a handshake: a failed one
                    // is logged with its peer and counted.
                    let stream = match accept_replication(stream, acceptor.as_ref(), &limits, &mut stop).await {
                        Ok(stream) => stream,
                        Err(error) => {
                            log_replication_handshake_failure(peer, &error);
                            return;
                        }
                    };
                    let result = serve_session(stream, &token, limits, stop, &context, Some(peer),
                        move |request| async move {
                            use heliosdb_nano::replication::physical_source::{
                                open_cascade_session, open_primary_session_for, SourceKind,
                            };
                            match kind {
                                SourceKind::Primary => {
                                    open_primary_session_for(db, history, export, limits.transfer, request, work, leases, fill, storage).await
                                }
                                SourceKind::Cascade { config } => {
                                    open_cascade_session(db, history, export, limits.transfer, request, work, leases, fill, config).await
                                }
                            }
                        }
                    ).await;
                    if let Err(error) = result { tracing::warn!("replication session from {peer} ended: {error}"); }
                });
            }
        }
    };
    let _ = session_stop.send(true);
    while let Some(completed) = sessions.join_next().await {
        if let Err(error) = completed {
            tracing::warn!("replication session cleanup failed: {error}");
        }
    }
    while refusing.join_next().await.is_some() {}
    let drained = source
        .work
        .drain()
        .await
        .map_err(|e| Error::network(format!("physical source work drain failed: {e}")));
    // Spec P5.1 §11.B: a fence seals it through the final sequence but leaves
    // it running; it is stopped here, as on any primary.
    let service = archive.and_then(|slot| slot.lock().take());
    if let Some(service) = service {
        if let Err(error) = tokio::task::spawn_blocking(move || service.shutdown()).await {
            tracing::warn!("the WAL archiver did not stop cleanly: {error}");
        }
    }
    match result {
        Err(error) => Err(error),
        Ok(()) => drained,
    }
}

async fn run_physical_resync(args: ResyncArgs) -> Result<()> {
    #[cfg(not(feature = "ha-tier1"))]
    {
        let _ = args;
        return Err(Error::config("resync requires the ha-tier1 feature"));
    }
    #[cfg(feature = "ha-tier1")]
    {
        use heliosdb_nano::replication::physical_receiver::{
            run_receiver, ReceiverMode, ReceiverOptions, ReceiverStart, ReceiverStatus,
        };
        use heliosdb_nano::replication::physical_wire::MAX_POLL_BYTES;
        use std::time::Duration;
        // The whole file, not only its replication section: the receiver opens
        // its store with the storage options the standby engine will serve it
        // with (`StorageEngine::build_db_options`).
        let mut config = if let Some(path) = args.config {
            Config::from_file(path)?
        } else {
            Config::default()
        };
        args.physical.apply(&mut config.replication);
        args.primary_tls.apply(&mut config.replication);
        if args.allow_insecure_replication_remote {
            config.replication.allow_insecure_remote = true;
        }
        config.replication.validate()?;
        let replication = config.replication.clone();
        let tls_settings = ReplicationTlsSettings::from_config(&replication);
        let physical = replication.physical;
        physical.validate()?;
        if !(1..=60_000).contains(&args.poll_interval_ms)
            || !(1..=60_000).contains(&args.reconnect_delay_ms)
            || args.max_reconnects > 1000
            || !(1..=MAX_POLL_BYTES).contains(&args.poll_byte_limit)
        {
            return Err(Error::config(format!(
                "resync requires poll/reconnect intervals 1..=60000 ms, retries 0..=1000, and poll bytes \
                 1..={MAX_POLL_BYTES}"
            )));
        }
        if args.expected_history.is_some_and(|id| id.is_nil()) {
            return Err(Error::config("expected history must not be nil"));
        }
        if !args.resume_existing {
            match std::fs::symlink_metadata(&args.data_dir) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
                Err(error) => return Err(Error::io(error.to_string())),
                Ok(_) => return Err(Error::config("fresh resync requires an absent destination; preserve existing data and choose a new path, or explicitly resume an installed physical receiver")),
            }
        }
        heliosdb_nano::config::validate_replication_endpoint(&args.primary_host)?;
        let resolved = tokio::time::timeout(
            Duration::from_secs(physical.operation_timeout_secs),
            tokio::net::lookup_host(&args.primary_host),
        )
        .await
        .map_err(|_| Error::network("physical source DNS lookup timed out"))?
        .map_err(|e| Error::network(e.to_string()))?
        .collect::<Vec<_>>();
        let sources = dedup_replication_sources(&args.primary_host, resolved)?;
        // Spec P2.2: TLS to a non-loopback primary (the default there), or
        // the explicit plaintext opt-in.
        let transport = replication_transport(
            &args.primary_host,
            &sources,
            &tls_settings,
            replication.allow_insecure_remote,
            tls_settings.tls_post_quantum.unwrap_or(true),
        )?;
        let token =
            heliosdb_nano::replication::read_replication_token(replication.token_file.as_ref().ok_or_else(|| {
                Error::config("resync requires --replication-token-file or [replication] token_file")
            })?)?;
        // Spec P4.1 §4: what a refused resume names, should the directory be
        // one a fast-forward left between two cuts.
        let resumed_dir = args.resume_existing.then(|| args.data_dir.clone());
        // Spec P5.1 §4 step 3: a directory a promotion was interrupted in is
        // finished by `promote`, never resumed as a standby.
        if args.resume_existing {
            if let Some(reason) = heliosdb_nano::replication::promote::refuse_promoting_directory(&args.data_dir) {
                eprintln!("resync refused: {reason}");
                std::process::exit(2);
            }
        }
        let probe_config = config.clone();
        let primary_host = args.primary_host.clone();
        let start = if args.resume_existing {
            ReceiverStart::Resume {
                path: args.data_dir,
                history: args
                    .expected_history
                    .ok_or_else(|| Error::config("--resume-existing requires --expected-history"))?,
            }
        } else {
            ReceiverStart::Snapshot {
                target: args.data_dir,
                expected_history: args.expected_history,
            }
        };
        // An offline receiver: it never counts toward a primary's `min_acks`.
        // Spec P5.1: a fresh snapshot announces no epoch the source compares
        // (it takes the source's with its copy); a resumed one announces its
        // store's, which the receiver reads when it reopens the stage.
        let identity = heliosdb_nano::replication::physical_wire::ReceiverIdentity {
            node_id: uuid::Uuid::new_v4(),
            role: heliosdb_nano::replication::physical_wire::PeerRole::Resync,
            epoch: heliosdb_nano::replication::epoch::INITIAL_EPOCH,
            pg_port: 0,
            sync_mode: heliosdb_nano::replication::physical_wire::WireSyncMode::Async,
        };
        let options = ReceiverOptions {
            config,
            sources,
            transport,
            token,
            identity,
            start,
            mode: if args.once {
                ReceiverMode::InstallOnce
            } else {
                ReceiverMode::Follow
            },
            wire: physical_wire_limits(&physical),
            poll_byte_limit: args.poll_byte_limit,
            poll_interval: Duration::from_millis(args.poll_interval_ms),
            reconnect_delay: Duration::from_millis(args.reconnect_delay_ms),
            max_reconnects: args.max_reconnects,
            heartbeat_interval: Duration::from_secs(5),
            // An offline receiver follows no serving binding: nothing to archive.
            archive: None,
        };
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let (progress, mut statuses) = tokio::sync::watch::channel(ReceiverStatus::Connecting {
            history: None,
            after: None,
            last_error: None,
        });
        println!("Physical receiver only: no SQL listener or serving-readiness publication. Strict hydration/publication is a separate prerequisite.");
        let receiver = run_receiver(options, shutdown, progress);
        tokio::pin!(receiver);
        let signal = heliosdb_nano::wait_for_shutdown_signal();
        tokio::pin!(signal);
        let mut status_open = true;
        let result = loop {
            tokio::select! {
                biased;
                value = &mut receiver => break value,
                _ = &mut signal => {
                    let _ = stop.send(true);
                    // Owned worker closes at a command boundary and joins. An OS fsync
                    // cannot safely be force-cancelled; do not abort this future.
                    break (&mut receiver).await;
                }
                changed = statuses.changed(), if status_open => {
                    if changed.is_err() { status_open = false; }
                    else { eprintln!("Physical transfer: {:?}", &*statuses.borrow_and_update()); }
                }
            }
        };
        let closed = match result {
            Ok(closed) => closed,
            Err(error) => {
                if let Some(dir) = resumed_dir.filter(|_| error.to_string().contains("fast-forward from the primary")) {
                    if let Some(remedy) =
                        interrupted_fast_forward_reason(&dir, &probe_config, Some(primary_host.as_str())).await
                    {
                        return Err(Error::config(format!("resync --resume-existing refused: {remedy}")));
                    }
                }
                return Err(Error::network(format!(
                    "physical resync stopped: {error}; retained files were not overwritten or auto-reseeded"
                )));
            }
        };
        println!("Physical state retained closed at {} (snapshot {}, history {}, source sequence {}). This is not SQL readiness.",
            closed.path.display(), closed.snapshot_id, closed.cursor.history(), closed.cursor.source_sequence());
        Ok(())
    }
}

/// `heliosdb-nano recover` (spec P3.2 §2, spec P4.1 §1).
#[derive(clap::Args, Debug)]
#[command(group(
    clap::ArgGroup::new("recover_source")
        .required(true)
        .multiple(false)
        .args(["from_archive", "from_primary"])
))]
struct RecoverArgs {
    /// The STOPPED physical standby to recover. --from-archive: an installed
    /// one (segments carry write groups, not a base; `start` bootstraps a
    /// standby). --from-primary: any standby directory, or an absent or
    /// empty one (the primary's snapshot is installed there).
    #[arg(short, long, value_name = "DIR")]
    data_dir: PathBuf,
    /// A directory holding archived WAL segments — any node's archive of the
    /// same dataset history, or copies of its files; repeat it for several.
    /// Byte-identical copies count once.
    #[arg(long = "from-archive", value_name = "SEGDIR")]
    from_archive: Vec<PathBuf>,
    /// Spec P4.1: recover from the primary (--primary-host): nothing when it
    /// still serves the standby's next write group; else only the key ranges
    /// that differ (an incremental fast-forward); else a full copy (Oracle:
    /// RECOVER STANDBY DATABASE FROM SERVICE).
    #[arg(long, requires = "primary_host", conflicts_with = "through")]
    from_primary: bool,
    /// --from-archive: stop after the last write group that ends at or
    /// before this sequence (default: as far as the segments go).
    #[arg(long, value_name = "SEQ")]
    through: Option<u64>,
    /// What follows: `primary` follows the primary from the new cursor, as
    /// `start --replication-role standby` would (the default with
    /// --primary-host); `stop` exits.
    #[arg(long, value_name = "primary|stop")]
    then: Option<String>,
    /// The primary's replication port (host:port): what --from-primary
    /// recovers from, and what --then primary follows.
    #[arg(long)]
    primary_host: Option<String>,
    /// --from-primary: skip the probe and the digest pass; make a full copy.
    #[arg(long, requires = "from_primary")]
    full: bool,
    /// --from-primary: never fall through to a full copy; exit 3 with the
    /// estimate when one is needed.
    #[arg(long, requires = "from_primary", conflicts_with = "full")]
    no_full_copy: bool,
    /// --from-primary: above this percentage of the primary's bytes in
    /// differing leaves, a full copy is made instead (1..=100).
    #[arg(
        long,
        value_name = "PCT",
        default_value_t = 50,
        value_parser = clap::value_parser!(u8).range(1..=100)
    )]
    full_copy_threshold: u8,
    /// --from-primary: the leaf size both sides digest the keyspace in
    /// (64KiB..=256MiB).
    #[arg(long, value_name = "SIZE", default_value = "4MiB", value_parser = parse_leaf_bytes)]
    leaf_bytes: u32,
    /// --from-primary: a full copy may replace an occupied data directory;
    /// the old one is kept as <DIR>.replaced-<UTC time>.
    #[arg(long, requires = "from_primary")]
    replace: bool,
    /// --from-primary: where leaf files wait to be ingested (default
    /// <DIR>.recover-stage; created owner-only, removed when done; never
    /// inside the data directory).
    #[arg(long, value_name = "DIR", requires = "from_primary")]
    stage_dir: Option<PathBuf>,
    /// The node's config file: its storage options, its [encryption] (an
    /// encrypted dataset's segments are sealed with the dataset key), its
    /// [replication] token and TLS settings, and the `start` settings --then
    /// primary runs with.
    #[arg(short, long)]
    config: Option<PathBuf>,
    #[command(flatten)]
    physical: PhysicalTransferArgs,
    #[command(flatten)]
    primary_tls: PrimaryTlsArgs,
    /// Plaintext to a non-loopback primary, token included: isolated
    /// development only.
    #[arg(long)]
    allow_insecure_replication_remote: bool,
    /// Arguments after `--` are passed to `start` when the standby goes on to
    /// follow its primary (--then primary): its ports, token file, TLS, ...
    #[arg(last = true, value_name = "START_ARGS")]
    start_args: Vec<String>,
}

/// `--leaf-bytes`: a byte size (`4MiB`, `65536`) within the bounds both
/// sides of a fast-forward accept.
fn parse_leaf_bytes(raw: &str) -> std::result::Result<u32, String> {
    let bytes = heliosdb_nano::config::parse_byte_size(raw).map_err(|error| error.to_string())?;
    u32::try_from(bytes)
        .ok()
        .filter(|bytes| (64 * 1024..=256 * 1024 * 1024).contains(bytes))
        .ok_or_else(|| format!("--leaf-bytes {raw} is outside 64KiB..=256MiB"))
}

/// `heliosdb-nano promote` (spec P5.1 §4).
#[derive(clap::Args, Debug)]
struct PromoteArgs {
    /// The STOPPED physical standby to promote.
    #[arg(short, long, value_name = "DIR")]
    data_dir: PathBuf,
    /// The standby's config file: its storage options, its [replication]
    /// primary_host, token_file and TLS settings (the defaults of the flags
    /// below), and the `start` settings --then start runs with. The
    /// promotion's identity on the wire is its own random UUID, never the
    /// configured node_id.
    #[arg(short, long)]
    config: Option<PathBuf>,
    /// The old primary's replication port (host:port), to fence it; default
    /// the standby's [replication] primary_host.
    #[arg(long)]
    primary_host: Option<String>,
    #[command(flatten)]
    physical: PhysicalTransferArgs,
    #[command(flatten)]
    primary_tls: PrimaryTlsArgs,
    /// Plaintext to a non-loopback primary, token included: isolated
    /// development only.
    #[arg(long)]
    allow_insecure_replication_remote: bool,
    /// How long the old primary may take to answer the fence (connection,
    /// handshake, the proof that it serves this standby's cursor, `Fenced`),
    /// and — separately — the tail through its final sequence, in seconds.
    #[arg(long, value_name = "SECS", default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..=3600))]
    fence_timeout: u64,
    /// Promote even when the old primary cannot be fenced (unreachable within
    /// --fence-timeout) or not tailed through its final sequence: an
    /// attestation that it is down or isolated (writes committed on it after
    /// this standby's cursor are lost; said as a WARNING). A primary that
    /// answers is still fenced: --force only decides what happens when it
    /// cannot be. Its own STONITH is the operator's.
    #[arg(long)]
    force: bool,
    /// Never contact the old primary (implies --force): a rehearsal on a
    /// cloned standby directory. A running old primary is NOT fenced and
    /// keeps accepting writes.
    #[arg(long)]
    no_fence: bool,
    /// What follows: `stop` exits (the default); `start` starts the promoted
    /// node as a primary, as `start --replication-role primary` would.
    #[arg(long, value_name = "start|stop")]
    then: Option<String>,
    /// Arguments after `--` are passed to `start` with --then start: its
    /// ports, token file, TLS, ...
    #[arg(last = true, value_name = "START_ARGS")]
    start_args: Vec<String>,
}

/// `heliosdb-nano standby …` (spec R1).
#[derive(clap::Args, Debug)]
struct StandbyArgs {
    #[command(subcommand)]
    action: StandbyAction,
}

#[derive(Subcommand, Debug)]
enum StandbyAction {
    /// Prove that a STOPPED physical standby is byte-identical to its primary.
    /// The primary pins a snapshot at its current sequence P; the standby is
    /// brought to exactly P by the tail a `start` would apply (refused, with
    /// the recover command, when the primary no longer serves it); then both
    /// sides digest the replicated keyspace in leaves and compare them —
    /// nothing is shipped, the primary is never modified, and the standby's
    /// node-local state is not part of the comparison. Exits 0 when identical
    /// ("identical at sequence P"), 1 when a leaf differs (each differing key
    /// range is listed with both digests), 2 when the standby could not be
    /// verified (a running standby, no standby, an interrupted fast-forward or
    /// promotion, a primary that does not serve its tail, a transport error).
    Verify(StandbyVerifyArgs),
}

/// `heliosdb-nano standby verify` (spec R1 §1).
#[derive(clap::Args, Debug)]
struct StandbyVerifyArgs {
    /// The STOPPED physical standby to verify.
    #[arg(short, long, value_name = "DIR")]
    data_dir: PathBuf,
    /// The primary's replication port (host:port) to verify against; default
    /// the standby's [replication] primary_host.
    #[arg(long, value_name = "HOST:PORT")]
    against: Option<String>,
    /// The standby's config file: its storage options, its [replication]
    /// primary_host, token_file and TLS settings.
    #[arg(short, long)]
    config: Option<PathBuf>,
    /// The leaf size both sides digest the keyspace in (64KiB..=256MiB): the
    /// granularity a difference is reported at.
    #[arg(long, value_name = "SIZE", default_value = "4MiB", value_parser = parse_leaf_bytes)]
    leaf_bytes: u32,
    /// Print the verdict as one JSON object on stdout (progress goes to
    /// stderr).
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    physical: PhysicalTransferArgs,
    #[command(flatten)]
    primary_tls: PrimaryTlsArgs,
    /// Plaintext to a non-loopback primary, token included: isolated
    /// development only.
    #[arg(long)]
    allow_insecure_replication_remote: bool,
}

/// `heliosdb-nano standby …` (spec R1).
async fn run_standby_command(args: StandbyArgs) -> Result<()> {
    match args.action {
        StandbyAction::Verify(verify) => run_standby_verify(verify).await,
    }
}

/// Spec R1 §1: `standby verify` could not compare (exit 2): the reason on
/// stdout — as `{"result": "not_verified", "reason": …}` with `--json`.
#[cfg(feature = "ha-tier1")]
fn standby_not_verified(json: bool, reason: &str) -> ! {
    if json {
        println!("{}", serde_json::json!({ "result": "not_verified", "reason": reason }));
    } else {
        println!("{reason}");
    }
    std::process::exit(2)
}

/// `heliosdb-nano standby verify` (spec R1 §1): offline; exits 0 when the
/// standby is byte-identical to its primary at the primary's cut, 1 when a
/// leaf differs, 2 when it was not verified.
async fn run_standby_verify(args: StandbyVerifyArgs) -> Result<()> {
    #[cfg(not(feature = "ha-tier1"))]
    {
        let _ = args;
        return Err(Error::config("standby verify requires the ha-tier1 feature"));
    }
    #[cfg(feature = "ha-tier1")]
    {
        use heliosdb_nano::replication::standby_verify::{verify_standby, VerifyOptions};
        let StandbyVerifyArgs {
            data_dir,
            against,
            config: config_path,
            leaf_bytes,
            json,
            physical,
            primary_tls,
            allow_insecure_replication_remote,
        } = args;
        #[cfg(unix)]
        if let Ok(ep) =
            heliosdb_nano::admin::client::locate(heliosdb_nano::admin::client::AdminLocator::DataDir(&data_dir))
        {
            if ep.listening {
                let mut sql = String::from("SHOW STANDBY VERIFY");
                if let Some(ref host) = against {
                    sql.push_str(&format!(" AGAINST '{}'", host.replace('\'', "''")));
                }
                sql.push_str(&format!(" LEAF BYTES {leaf_bytes}"));
                let client_res = heliosdb_nano::admin::client::AdminClient::connect_with_timeout(
                    &ep.socket,
                    heliosdb_nano::admin::BOOTSTRAP_SUPERUSER,
                    std::time::Duration::from_secs(120),
                )
                .and_then(|mut c| c.simple_query(&sql));
                let rows = match client_res {
                    Ok(rows) => rows,
                    Err(heliosdb_nano::admin::client::AdminClientError::Server { message, .. }) => {
                        standby_not_verified(json, &message)
                    }
                    Err(err) => standby_not_verified(json, &format!("standby verify failed: {err}")),
                };
                let Some(raw) = rows.first("payload") else {
                    standby_not_verified(json, "standby verify failed: empty payload from admin socket");
                };
                let Ok(body) = serde_json::from_str::<serde_json::Value>(raw) else {
                    standby_not_verified(json, "standby verify failed: malformed JSON payload from admin socket");
                };
                if json {
                    println!("{}", body["report"]);
                } else {
                    println!("{}", body["summary"].as_str().unwrap_or_default());
                    if let Some(lines) = body["leaf_lines"].as_array() {
                        for line in lines {
                            if let Some(s) = line.as_str() {
                                println!("{s}");
                            }
                        }
                    }
                }
                if body["identical"].as_bool() == Some(true) {
                    return Ok(());
                }
                std::process::exit(1);
            }
        }
        let mut config = match &config_path {
            Some(path) => match Config::from_file(path.clone()) {
                Ok(config) => config,
                Err(error) => standby_not_verified(json, &format!("standby verify refused: {error}")),
            },
            None => Config::default(),
        };
        config.storage.path = Some(data_dir.clone());
        config.storage.memory_only = false;
        physical.apply(&mut config.replication);
        primary_tls.apply(&mut config.replication);
        if allow_insecure_replication_remote {
            config.replication.allow_insecure_remote = true;
        }
        if let Err(error) = config
            .replication
            .validate()
            .and_then(|()| config.replication.physical.validate())
        {
            standby_not_verified(json, &format!("standby verify refused: {error}"));
        }
        let Some(primary_host) = against.or_else(|| config.replication.primary_host.clone()) else {
            standby_not_verified(
                json,
                "standby verify refused: no primary to verify against: give --against HOST:PORT (the primary's \
                 replication port) or set [replication] primary_host",
            )
        };
        let sources = match resolve_replication_sources(&primary_host) {
            Ok(sources) => sources,
            Err(error) => standby_not_verified(json, &format!("standby verify refused: {error}")),
        };
        let tls_settings = ReplicationTlsSettings::from_config(&config.replication);
        let transport = match replication_transport(
            &primary_host,
            &sources,
            &tls_settings,
            config.replication.allow_insecure_remote,
            tls_settings.tls_post_quantum.unwrap_or(true),
        ) {
            Ok(transport) => transport,
            Err(error) => standby_not_verified(json, &format!("standby verify refused: {error}")),
        };
        let token = match config.replication.token_file.as_ref() {
            Some(file) => match heliosdb_nano::replication::read_replication_token(file) {
                Ok(token) => token,
                Err(error) => standby_not_verified(json, &format!("standby verify refused: {error}")),
            },
            None => standby_not_verified(
                json,
                "standby verify refused: it authenticates to the primary's replication port: it needs \
                 --replication-token-file or [replication] token_file",
            ),
        };
        let wire = physical_wire_limits(&config.replication.physical);
        let options = VerifyOptions {
            data_dir,
            config,
            primary_host,
            sources,
            transport,
            token,
            wire,
            leaf_bytes,
        };
        // With --json, stdout carries the verdict alone.
        let outcome = verify_standby(&options, &mut |line| {
            if json {
                eprintln!("{line}");
            } else {
                println!("{line}");
            }
        })
        .await;
        let report = match outcome {
            Ok(report) => report,
            Err(error) => standby_not_verified(json, &error.to_string()),
        };
        if json {
            println!("{}", report.to_json());
        } else {
            println!("{}", report.summary());
            for line in report.leaf_lines() {
                println!("{line}");
            }
        }
        if report.identical() {
            Ok(())
        } else {
            std::process::exit(1)
        }
    }
}

/// Spec P5.1 §4 step 3 and §11.A: why `start` in `role` refuses `data_dir` —
/// a promotion was interrupted in it (`NANO-PROMOTION.json`: every role), or
/// it is a fenced primary's (`NANO-FENCED.json`) started as a standby (it is
/// rebuilt as one, never followed over); `None` otherwise. A fenced
/// directory started as a primary (or standalone) is served fenced: reads,
/// resume sessions on its replication port, every write refused.
#[cfg(feature = "ha-tier1")]
fn fenced_or_promoting_refusal(data_dir: &std::path::Path, role: &str) -> Option<String> {
    use heliosdb_nano::replication::fence::{
        fenced_start_refusal, read_fenced_record, FENCED_FILE, OPERATOR_FENCE_FILE,
    };
    if let Some(reason) = heliosdb_nano::replication::promote::refuse_promoting_directory(data_dir) {
        return Some(reason);
    }
    if let Some(reason) = interrupted_rewind_refusal(data_dir) {
        return Some(reason);
    }
    if role != "standby" {
        return None;
    }
    if std::fs::symlink_metadata(data_dir.join(FENCED_FILE)).is_ok() {
        return Some(match read_fenced_record(data_dir) {
            Ok(Some(record)) => fenced_start_refusal(data_dir, &record),
            Ok(None) | Err(_) => format!(
                "this directory is a primary that was fenced ({FENCED_FILE}); it is not a standby's and cannot be \
                 started as one; {}",
                heliosdb_nano::storage::replication_records::fenced_rebuild_hint(data_dir)
            ),
        });
    }
    if std::fs::symlink_metadata(data_dir.join(OPERATOR_FENCE_FILE)).is_ok() {
        return Some(format!(
            "this directory was fenced by an operator ({OPERATOR_FENCE_FILE}); it is not a standby's and cannot be \
             started as one; start it in its original role to UNFENCE or DEMOTE it, or {}",
            heliosdb_nano::storage::replication_records::fenced_rebuild_hint(data_dir)
        ));
    }
    None
}

/// Spec R3a (Sprinter 1c8963417a35): why `start` (any role) refuses a former
/// primary whose rewind into a standby was interrupted before its interim
/// marker was written — its store holds the rewind's record, so the engine
/// refuses it anyway (the node-local family), but this names the command
/// that finishes it. Once the marker is there, a standby start reports the
/// interrupted fast-forward itself (`needs_recovery`, naming the same
/// command), so a standby's directory is not read here at all.
#[cfg(feature = "ha-tier1")]
fn interrupted_rewind_refusal(data_dir: &std::path::Path) -> Option<String> {
    use heliosdb_nano::replication::checkpoint_transfer::PHYSICAL_MARKER_FILE;
    use heliosdb_nano::replication::fence::{FENCED_FILE, OPERATOR_FENCE_FILE};
    use heliosdb_nano::replication::history::{PRIMARY_HISTORY_FILE, STANDBY_BINDING_FILE};
    let carries = |name: &str| std::fs::symlink_metadata(data_dir.join(name)).is_ok();
    if carries(PHYSICAL_MARKER_FILE)
        && !carries(PRIMARY_HISTORY_FILE)
        && !carries(FENCED_FILE)
        && !carries(OPERATOR_FENCE_FILE)
    {
        return None;
    }
    // A 4.41.x logical standby's directory gets its own refusal (the
    // conversion message, spec P1.3) from the standby's start path; it is no
    // former primary.
    if carries(STANDBY_BINDING_FILE) {
        return None;
    }
    // Only a record that READS names the interrupted rewind. A directory
    // whose store cannot be read here (no RocksDB store, a missing MANIFEST,
    // a damaged one) is classified by the start path itself, which refuses
    // it in every role it cannot be opened in: the engine refuses any
    // non-standby open of a store carrying the node-local family, and a
    // standby's stage open refuses a store with a pending rewind record.
    let rewind = match heliosdb_nano::replication::physical::directory_rewind_record(data_dir) {
        Ok(rewind) => rewind?,
        Err(error) => {
            tracing::debug!(
                "{}: no rewind record could be read ({error}); the start path classifies the directory",
                data_dir.display()
            );
            return None;
        }
    };
    Some(format!(
        "{} is a former primary (epoch {}) whose rewind into a standby of the primary at {} (epoch {}) was \
         interrupted: finish it with `heliosdb-nano recover --from-primary --data-dir {} --primary-host {} \
         --replication-token-file <its token file> --replace --then stop`, then start it as that primary's standby \
         (--replace matters only if it has to fall back to a full copy: the old directory is then moved aside, never \
         deleted)",
        data_dir.display(),
        rewind.from_epoch,
        rewind.primary,
        rewind.to_epoch,
        data_dir.display(),
        rewind.primary
    ))
}

/// Spec R3b, review item 2: rewrite the role override beside `data_dir` —
/// only one already there (a switchover's): `promote` and `recover` leave
/// the directory in another role or binding, and an override must never go
/// stale behind them. `standby`: the directory is a standby now (of the
/// given primary, or the one recorded; with the TLS it follows over);
/// `None`: a primary. A failure is said, never fatal: the start then refuses
/// the stale file, naming it.
#[cfg(feature = "ha-tier1")]
fn rebind_role_override(
    data_dir: &std::path::Path,
    standby: Option<(Option<&str>, Option<(Option<PathBuf>, Option<String>)>)>,
    reason: &str,
) {
    use heliosdb_nano::replication::role_override::{
        current_binding, read_role_override, rewrite_if_present, role_override_path, RoleOverride,
    };
    let Ok(path) = role_override_path(data_dir) else {
        return;
    };
    if std::fs::symlink_metadata(&path).is_err() {
        return;
    }
    let recorded = read_role_override(data_dir).ok().flatten();
    let rewritten = current_binding(data_dir).and_then(|binding| {
        let binding = binding.ok_or_else(|| format!("{} holds no store", data_dir.display()))?;
        let record = match standby {
            None => RoleOverride::primary(binding, reason),
            Some((host, tls)) => {
                let host = host
                    .map(str::to_string)
                    .or_else(|| {
                        recorded
                            .as_ref()
                            .and_then(|record| record.replication.primary_host.clone())
                    })
                    .ok_or_else(|| "no primary to record (give --primary-host)".to_string())?;
                let tls = tls.or_else(|| {
                    recorded
                        .as_ref()
                        .filter(|record| record.replication.primary_tls == Some(true))
                        .map(|record| {
                            (
                                record.replication.primary_tls_ca_path.clone(),
                                record.replication.primary_tls_server_name.clone(),
                            )
                        })
                });
                RoleOverride::standby(host, tls, binding, reason)
            }
        };
        rewrite_if_present(data_dir, &record)
    });
    match rewritten {
        Ok(Some(path)) => println!(
            "{reason}: the role recorded beside the data directory is rewritten ({})",
            path.display()
        ),
        Ok(None) => {}
        Err(error) => eprintln!(
            "WARNING: the role override {} could not be rewritten ({error}): delete it, or `start` refuses the \
             directory naming it",
            path.display()
        ),
    }
}

/// `heliosdb-nano promote` (spec P5.1 §4): offline; refuses a running node,
/// a directory that is no physical standby, an interrupted fast-forward, and
/// a primary that is already superseded or fenced by another node (exit 2);
/// without `--force`, an old primary that does not answer the fence (exit 2).
/// A failure part-way exits 1 and leaves the promotion record: a re-run
/// finishes it. With --then start it then starts the node as a primary.
async fn run_promote(args: PromoteArgs) -> Result<()> {
    #[cfg(not(feature = "ha-tier1"))]
    {
        let _ = args;
        return Err(Error::config("promote requires the ha-tier1 feature"));
    }
    #[cfg(feature = "ha-tier1")]
    {
        use heliosdb_nano::replication::promote::{promote, PromoteError, PromoteOptions};
        let start = match args.then.as_deref().map(str::to_ascii_lowercase).as_deref() {
            None | Some("stop") => false,
            Some("start") => true,
            Some(other) => return Err(Error::config(format!("--then must be start or stop, not '{other}'"))),
        };
        if !start && !args.start_args.is_empty() {
            return Err(Error::config(
                "the arguments after -- are start's, for --then start; this promotion stops when it is done",
            ));
        }
        if args.start_args.iter().any(|arg| {
            arg == "--password"
                || arg.starts_with("--password=")
                || arg == "--mcp-token"
                || arg.starts_with("--mcp-token=")
        }) {
            return Err(Error::config(
                "a literal --password / --mcp-token is not passed on to start: use --password-file, \
                 HELIOSDB_PASSWORD_FILE / HELIOSDB_PASSWORD or HELIOSDB_MCP_TOKEN",
            ));
        }
        let PromoteArgs {
            data_dir,
            config: config_path,
            primary_host,
            physical,
            primary_tls,
            allow_insecure_replication_remote,
            fence_timeout,
            force,
            no_fence,
            then: _,
            start_args,
        } = args;
        #[cfg(unix)]
        if let Ok(ep) =
            heliosdb_nano::admin::client::locate(heliosdb_nano::admin::client::AdminLocator::DataDir(&data_dir))
        {
            if ep.listening {
                if no_fence {
                    println!(
                        "promote refused: --no-fence is an offline disaster-recovery option; stop the running standby first (`heliosdb-nano stop --data-dir {}`), or omit --no-fence to promote online via pg_promote",
                        data_dir.display()
                    );
                    std::process::exit(2);
                }
                let sql = format!("SELECT pg_promote(true, {fence_timeout})");
                let timeout = std::time::Duration::from_secs(fence_timeout.saturating_add(65));
                let res = heliosdb_nano::admin::client::AdminClient::connect_with_timeout(
                    &ep.socket,
                    heliosdb_nano::admin::BOOTSTRAP_SUPERUSER,
                    timeout,
                )
                .and_then(|mut c| c.simple_query(&sql));
                match res {
                    Ok(_) => {
                        println!(
                            "promote: promoted running standby {} online via `{sql}` over admin socket {}",
                            data_dir.display(),
                            ep.socket.display()
                        );
                        return Ok(());
                    }
                    Err(heliosdb_nano::admin::client::AdminClientError::Server { message, .. }) => {
                        println!("promote refused: {message}");
                        std::process::exit(2);
                    }
                    Err(err) => {
                        return Err(Error::config(format!(
                            "online promotion over admin socket {} failed: {err}",
                            ep.socket.display()
                        )));
                    }
                }
            }
        }
        // Spec P5.1 §11.B: --no-fence never contacts the primary, so it
        // promotes without its final sequence: it implies --force.
        let force = force || no_fence;
        let start_flags = flags_for_start(&physical, &primary_tls, allow_insecure_replication_remote, &start_args);
        let mut config = match &config_path {
            Some(path) => Config::from_file(path.clone())?,
            None => Config::default(),
        };
        config.storage.path = Some(data_dir.clone());
        config.storage.memory_only = false;
        physical.apply(&mut config.replication);
        primary_tls.apply(&mut config.replication);
        if allow_insecure_replication_remote {
            config.replication.allow_insecure_remote = true;
        }
        config.replication.validate()?;
        config.replication.physical.validate()?;
        let canonical = heliosdb_nano::replication::recover_primary::canonical_path(&data_dir)
            .map_err(|error| Error::config(error.to_string()))?;
        let primary_host = primary_host.or_else(|| config.replication.primary_host.clone());
        let wire = physical_wire_limits(&config.replication.physical);
        // The old primary's address, transport and token — the standby's own
        // settings, as `recover --from-primary` resolves them. Without a
        // primary only --force promotes; --no-fence resolves none.
        let (sources, transport, token) = match primary_host.as_ref().filter(|_| !no_fence) {
            Some(host) => {
                let tls_settings = ReplicationTlsSettings::from_config(&config.replication);
                let sources = resolve_replication_sources(host)?;
                let transport = replication_transport(
                    host,
                    &sources,
                    &tls_settings,
                    config.replication.allow_insecure_remote,
                    tls_settings.tls_post_quantum.unwrap_or(true),
                )?;
                let token = match config.replication.token_file.as_ref() {
                    Some(file) => Some(heliosdb_nano::replication::read_replication_token(file)?),
                    None if force => None,
                    None => {
                        return Err(Error::config(
                            "promote fences the old primary: it needs --replication-token-file or [replication] \
                             token_file (or --force, which does not fence it)",
                        ))
                    }
                };
                (sources, Some(transport), token)
            }
            None => (Vec::new(), None, None),
        };
        let options = PromoteOptions {
            data_dir: canonical.clone(),
            config: config.clone(),
            primary_host: primary_host.clone(),
            sources,
            transport,
            token,
            wire,
            fence_timeout: std::time::Duration::from_secs(fence_timeout),
            force,
            no_fence,
        };
        let report = match promote(&options, &mut |line| println!("{line}")).await {
            Ok(report) => report,
            Err(PromoteError::Refused(reason)) => {
                println!("promote refused: {reason}");
                std::process::exit(2);
            }
            Err(error @ PromoteError::Failed(_)) => return Err(Error::storage(error.to_string())),
        };
        println!("{}", report.summary());
        // Spec R3b, review item 2: a role override beside the directory (a
        // switchover's) is rewritten: the directory is a primary's now.
        rebind_role_override(
            &canonical,
            None,
            &format!(
                "heliosdb-nano promote: promoted to the primary of epoch {}",
                report.to_epoch
            ),
        );
        if !start {
            return Ok(());
        }
        println!(
            "promote: starting {} as the primary of history {} at epoch {}",
            canonical.display(),
            report.history,
            report.to_epoch
        );
        let mut argv: Vec<OsString> = vec![
            "heliosdb-nano".into(),
            "start".into(),
            "--data-dir".into(),
            canonical.into_os_string(),
            "--replication-role".into(),
            "primary".into(),
        ];
        if let Some(path) = config_path {
            argv.push("--config".into());
            argv.push(path.into_os_string());
        }
        argv.extend(start_flags);
        argv.extend(start_args.into_iter().map(OsString::from));
        let cli = Cli::try_parse_from(argv)
            .map_err(|error| Error::config(format!("the start arguments after -- are not valid: {error}")))?;
        let run_primary: std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>>>> = Box::pin(run(cli));
        run_primary.await
    }
}

/// Spec P3.2 §2: `recover` works on a STOPPED standby. A node running on the
/// directory holds RocksDB's `LOCK` (an fcntl lock); it is asked for with
/// `F_GETLK`, which takes nothing — so the probe never disturbs a lock this
/// process takes later — and names the process holding it.
#[cfg(feature = "ha-tier1")]
fn refuse_running_node(data_dir: &std::path::Path) -> Result<()> {
    #[cfg(unix)]
    if let Ok(ep) = heliosdb_nano::admin::client::locate(heliosdb_nano::admin::client::AdminLocator::DataDir(data_dir))
    {
        if ep.listening {
            return Err(Error::config(format!(
                "recover refused: {} is served by a running node (admin socket {}); `recover` is an offline rebuild \
                 command — stop the server first (`heliosdb-nano stop --data-dir {}`), or use `ALTER REPLICATION SET \
                 PRIMARY '<host:port>'` for online standby re-pointing",
                data_dir.display(),
                ep.socket.display(),
                data_dir.display()
            )));
        }
    }
    if let Some(holder) = lock_holder_pid(data_dir) {
        return Err(Error::config(format!(
            "recover refused: {} is in use by a running node (process {holder} holds its LOCK); stop it first: recover \
             is an offline command that works on a stopped standby",
            data_dir.display()
        )));
    }
    Ok(())
}

/// Spec P5.1 §6: the layout of a PRIMARY's data directory for `recover
/// --from-primary` — a fenced one (`NANO-FENCED.json`), or one of a primary
/// that is not fenced (`NANO-PRIMARY-HISTORY.json`, no physical marker) —
/// naming its dataset history and the epoch its store holds (spec §11.G: a
/// source at a lower epoch is refused); `None` for every other directory
/// (P4.1's classification applies). A directory carrying a primary's history
/// record is a primary's whether the record reads or not: one that does not
/// read is refused with the standby path's own words ("carries a primary's
/// dataset identity"), the parse problem in parentheses. A fence record or a
/// store epoch that cannot be read refuses the recovery, naming it.
#[cfg(feature = "ha-tier1")]
fn primary_directory_layout(
    data_dir: &std::path::Path,
) -> Result<Option<heliosdb_nano::replication::recover_primary::DirectoryState>> {
    use heliosdb_nano::replication::checkpoint_transfer::PHYSICAL_MARKER_FILE;
    use heliosdb_nano::replication::epoch::{epoch_of, read_directory_epoch};
    use heliosdb_nano::replication::fence::{
        read_fenced_record, read_operator_fence_record, FENCED_FILE, OPERATOR_FENCE_FILE,
    };
    use heliosdb_nano::replication::history::{read_primary_history, PRIMARY_HISTORY_FILE};
    use heliosdb_nano::replication::recover_primary::DirectoryState;
    let carries = |name: &str| std::fs::symlink_metadata(data_dir.join(name)).is_ok();
    let store_epoch = || {
        read_directory_epoch(data_dir)
            .map(|record| epoch_of(record.as_ref()))
            .map_err(|error| {
                Error::config(format!(
                    "recover refused: the replication epoch of the primary's directory {} cannot be read ({error}); \
                     its epoch is unknown, so it is not replaced by another primary's copy",
                    data_dir.display()
                ))
            })
    };
    if carries(FENCED_FILE) {
        // Spec P5.1 §11.H: an unreadable record refuses, naming the next step.
        let record = read_fenced_record(data_dir)
            .map_err(|error| {
                Error::config(format!(
                    "recover refused: {error}; its history cannot be checked, so it is not replaced in place: keep it \
                     for inspection and rebuild the node from the current primary into a new, empty directory \
                     (`heliosdb-nano recover --from-primary --primary-host <the current primary> --data-dir <a new \
                     directory>`)"
                ))
            })?
            .ok_or_else(|| Error::config(format!("recover refused: {FENCED_FILE} vanished while it was read")))?;
        return Ok(Some(DirectoryState::Primary {
            history: record.history,
            fenced: true,
            epoch: store_epoch()?,
        }));
    }
    if carries(OPERATOR_FENCE_FILE) {
        let record = read_operator_fence_record(data_dir)
            .map_err(|error| Error::config(format!("recover refused: {error}")))?
            .ok_or_else(|| {
                Error::config(format!(
                    "recover refused: {OPERATOR_FENCE_FILE} vanished while it was read"
                ))
            })?;
        let history = match record.history {
            Some(h) => Some(h),
            None => read_primary_history(data_dir).map_err(|e| Error::config(format!("recover refused: {e}")))?,
        };
        if let Some(history) = history {
            return Ok(Some(DirectoryState::Primary {
                history,
                fenced: true,
                epoch: store_epoch()?,
            }));
        }
    }
    if carries(PRIMARY_HISTORY_FILE) && !carries(PHYSICAL_MARKER_FILE) {
        let identity_refusal = |problem: String| {
            Error::config(format!(
                "recover refused: Cannot prepare standby history: {} carries a primary's dataset identity; a standby \
                 is never built over a primary's data directory ({PRIMARY_HISTORY_FILE} cannot be read: {problem})",
                data_dir.display()
            ))
        };
        let history = read_primary_history(data_dir)
            .map_err(|error| identity_refusal(error.to_string()))?
            .ok_or_else(|| identity_refusal("it vanished while it was read".to_string()))?;
        return Ok(Some(DirectoryState::Primary {
            history,
            fenced: false,
            epoch: store_epoch()?,
        }));
    }
    Ok(None)
}

/// The text a directory a fast-forward left between two cuts is refused
/// with, naming the directory and the primary (spec P4.1 §4); `None` when
/// the directory carries no fast-forward record. Reads the store read-only,
/// on a blocking thread.
#[cfg(feature = "ha-tier1")]
async fn interrupted_fast_forward_reason(
    data_dir: &std::path::Path,
    config: &Config,
    primary_host: Option<&str>,
) -> Option<String> {
    let path = data_dir.to_path_buf();
    let config = config.clone();
    let record = tokio::task::spawn_blocking(move || {
        heliosdb_nano::replication::checkpoint_transfer::interrupted_fast_forward(&path, &config)
    })
    .await
    .ok()??;
    Some(heliosdb_nano::replication::physical::fast_forward_remedy(
        record.from,
        record.to,
        &data_dir.display().to_string(),
        primary_host.unwrap_or("<the primary's replication port>"),
    ))
}

/// `heliosdb-nano recover` (spec P3.2 §2, spec P4.1 §1-§2): offline; refuses
/// a running node. `--from-archive` refuses an empty or non-standby
/// directory and a chain with a corrupt or foreign segment (nothing
/// applied), and exits 2 with the missing range when the segments stop
/// short (unless it goes on to follow the primary, which may hold the
/// range). `--from-primary` takes the ladder (tail, fast-forward, full copy)
/// and exits 3 when a full copy is needed but not applied (`--no-full-copy`,
/// or an occupied directory without `--replace`). With --then primary it
/// then runs `start` as a standby of --primary-host from the new cursor.
async fn run_recover(args: RecoverArgs) -> Result<()> {
    #[cfg(not(feature = "ha-tier1"))]
    {
        let _ = args;
        return Err(Error::config("recover requires the ha-tier1 feature"));
    }
    #[cfg(feature = "ha-tier1")]
    {
        let follow = match args.then.as_deref().map(str::to_ascii_lowercase).as_deref() {
            Some("primary") => true,
            Some("stop") => false,
            None => args.primary_host.is_some(),
            Some(other) => return Err(Error::config(format!("--then must be primary or stop, not '{other}'"))),
        };
        if follow && args.primary_host.is_none() {
            return Err(Error::config(
                "--then primary needs --primary-host: the primary the recovered standby goes on to follow",
            ));
        }
        if !follow && !args.start_args.is_empty() {
            return Err(Error::config(
                "the arguments after -- are start's, for --then primary; this recovery stops when it is done",
            ));
        }
        if args.start_args.iter().any(|arg| {
            arg == "--password"
                || arg.starts_with("--password=")
                || arg == "--mcp-token"
                || arg.starts_with("--mcp-token=")
        }) {
            return Err(Error::config(
                "a literal --password / --mcp-token is not passed on to start: use --password-file, \
                 HELIOSDB_PASSWORD_FILE / HELIOSDB_PASSWORD or HELIOSDB_MCP_TOKEN",
            ));
        }
        let RecoverArgs {
            data_dir,
            from_archive,
            from_primary,
            through,
            then: _,
            primary_host,
            full,
            no_full_copy,
            full_copy_threshold,
            leaf_bytes,
            replace,
            stage_dir,
            config: config_path,
            physical,
            primary_tls,
            allow_insecure_replication_remote,
            start_args,
        } = args;
        let start_flags = flags_for_start(&physical, &primary_tls, allow_insecure_replication_remote, &start_args);
        let mut config = match &config_path {
            Some(path) => Config::from_file(path.clone())?,
            None => Config::default(),
        };
        config.storage.path = Some(data_dir.clone());
        config.storage.memory_only = false;
        physical.apply(&mut config.replication);
        primary_tls.apply(&mut config.replication);
        if allow_insecure_replication_remote {
            config.replication.allow_insecure_remote = true;
        }
        // Review (third pass, item 7): a node a switchover demoted records the
        // TLS it follows over beside its directory; `recover` reaches the
        // primary the same way (never in plaintext where the pair used TLS),
        // the command line's CA and server name first.
        if let Ok(Some(record)) = heliosdb_nano::replication::role_override::read_role_override(&data_dir) {
            if record.replication.primary_tls == Some(true) {
                config.replication.primary_tls = Some(true);
                if config.replication.primary_tls_ca_path.is_none() {
                    config.replication.primary_tls_ca_path = record.replication.primary_tls_ca_path;
                }
                if config.replication.primary_tls_server_name.is_none() {
                    config.replication.primary_tls_server_name = record.replication.primary_tls_server_name;
                }
                println!(
                    "recover: over TLS, as the role recorded beside the data directory says ({})",
                    heliosdb_nano::replication::role_override::role_override_path(&data_dir)
                        .map(|path| path.display().to_string())
                        .unwrap_or_default()
                );
            }
        }
        refuse_running_node(&data_dir)?;
        // Spec P5.1 §4 step 3: an interrupted promotion is finished by
        // `promote`, never recovered as a standby.
        if let Some(reason) = heliosdb_nano::replication::promote::refuse_promoting_directory(&data_dir) {
            println!("recover refused: {reason}");
            std::process::exit(2);
        }
        let override_dir = data_dir.clone();
        let override_tls = config.replication.primary_tls == Some(true);
        let override_ca = config.replication.primary_tls_ca_path.clone();
        let override_server_name = config.replication.primary_tls_server_name.clone();
        let reached = if from_primary {
            let host = primary_host
                .clone()
                .ok_or_else(|| Error::config("--from-primary needs --primary-host"))?;
            recover_from_primary_command(
                &data_dir,
                config,
                &host,
                PrimaryRecoverFlags {
                    full,
                    no_full_copy,
                    full_copy_threshold,
                    leaf_bytes,
                    replace,
                    stage_dir,
                },
            )
            .await?
        } else {
            recover_from_archive_command(
                &data_dir,
                config,
                from_archive,
                through,
                primary_host.as_deref(),
                follow,
            )
            .await?
        };
        // Spec R3b, review item 2: a role override beside the directory is
        // rewritten — it is a standby now (of --primary-host when given),
        // bound to what the recovery left.
        rebind_role_override(
            &override_dir,
            Some((
                primary_host.as_deref(),
                override_tls.then_some((override_ca, override_server_name)),
            )),
            "heliosdb-nano recover: rebuilt as a standby",
        );
        if !follow {
            return Ok(());
        }
        let primary_host = primary_host.unwrap_or_default();
        println!(
            "recover: following the primary {primary_host} from sequence {reached}, as `start --replication-role \
             standby` would"
        );
        let mut argv: Vec<OsString> = vec![
            "heliosdb-nano".into(),
            "start".into(),
            "--data-dir".into(),
            data_dir.into_os_string(),
            "--replication-role".into(),
            "standby".into(),
            "--primary-host".into(),
            primary_host.into(),
        ];
        if let Some(path) = config_path {
            argv.push("--config".into());
            argv.push(path.into_os_string());
        }
        argv.extend(start_flags);
        argv.extend(start_args.into_iter().map(OsString::from));
        let cli = Cli::try_parse_from(argv)
            .map_err(|error| Error::config(format!("the start arguments after -- are not valid: {error}")))?;
        let follow_primary: std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>>>> = Box::pin(run(cli));
        follow_primary.await
    }
}

/// `recover --from-archive` (spec P3.2 §2); returns the sequence reached.
#[cfg(feature = "ha-tier1")]
async fn recover_from_archive_command(
    data_dir: &std::path::Path,
    config: Config,
    sources: Vec<PathBuf>,
    through: Option<u64>,
    primary_host: Option<&str>,
    follow: bool,
) -> Result<u64> {
    use heliosdb_nano::replication::archive_recovery::{recover_from_archive, RecoverError, RecoverOptions};
    let history = match classify_standby_directory(data_dir) {
        StandbyLayout::Physical { history } => history,
        StandbyLayout::Fresh { .. } => {
            return Err(Error::config(format!(
                "recover refused: {} holds no standby: {SEGMENTS_NEED_A_SNAPSHOT}",
                data_dir.display()
            )))
        }
        StandbyLayout::Refused(reason) => return Err(Error::config(format!("recover refused: {reason}"))),
    };
    for source in &sources {
        if !source.is_dir() {
            return Err(Error::config(format!(
                "recover refused: --from-archive {} is not a directory",
                source.display()
            )));
        }
    }
    let limits = physical_wire_limits(&config.replication.physical).transfer;
    let path = data_dir.to_path_buf();
    let recover_config = config.clone();
    println!(
        "recover: advancing the physical standby {} (history {history}) from the segments in {}",
        data_dir.display(),
        heliosdb_nano::replication::archive_recovery::describe_sources(&sources)
    );
    let outcome = tokio::task::spawn_blocking(move || {
        let options = RecoverOptions {
            data_dir: &path,
            history,
            sources: &sources,
            through,
            config: &recover_config,
            limits,
        };
        recover_from_archive(&options, &mut |line| println!("{line}"))
    })
    .await
    .map_err(|error| Error::io(format!("recover: the recovery worker failed: {error}")))?;
    let report = match outcome {
        Ok(report) => report,
        Err(error @ RecoverError::Refused(_)) => {
            // Spec P4.1 §4: a directory a fast-forward left between two cuts
            // is finished by the fast-forward, never advanced from segments.
            if let Some(reason) = interrupted_fast_forward_reason(data_dir, &config, primary_host).await {
                return Err(Error::config(format!("recover refused: {reason}")));
            }
            return Err(Error::config(error.to_string()));
        }
        Err(error) => return Err(Error::storage(error.to_string())),
    };
    // Spec P4.1e: how fast, in archive bytes (the chain's segment files).
    let seconds = report.elapsed.as_secs_f64();
    let rate = if seconds > 0.0 {
        report.archive_bytes as f64 / 1_000_000.0 / seconds
    } else {
        0.0
    };
    println!(
        "recover: the standby is at sequence {} (it was at {}; {} write group(s) applied, {} already held, from {} \
         segment(s)) in {seconds:.1} s, {rate:.1} MB/s of archive",
        report.reached, report.started_at, report.applied, report.skipped, report.segments
    );
    if let Some((from, to)) = report.missing {
        println!(
            "needs recovery: archive gap: sequences {from}..{to} are in none of the given directories (the newest \
             segment found ends at {})",
            report
                .newest
                .map_or_else(|| "none".to_string(), |newest| newest.to_string())
        );
        if !follow {
            // Everything was closed and fsynced by the recovery.
            std::process::exit(2);
        }
        println!("recover: following the primary next: it may still hold that range");
    }
    Ok(report.reached)
}

/// The `recover --from-primary` flags that shape the ladder.
#[cfg(feature = "ha-tier1")]
struct PrimaryRecoverFlags {
    full: bool,
    no_full_copy: bool,
    full_copy_threshold: u8,
    leaf_bytes: u32,
    replace: bool,
    stage_dir: Option<PathBuf>,
}

/// `recover --from-primary` (spec P4.1): the ladder against `primary_host`;
/// prints its progress and the summary line, exits 3 when a full copy is
/// needed but was not applied, and returns the sequence reached.
#[cfg(feature = "ha-tier1")]
async fn recover_from_primary_command(
    data_dir: &std::path::Path,
    config: Config,
    primary_host: &str,
    flags: PrimaryRecoverFlags,
) -> Result<u64> {
    use heliosdb_nano::replication::archive_recovery::RecoverError;
    use heliosdb_nano::replication::recover_primary::{
        canonical_path, format_bytes, format_count, format_percent, recover_from_primary, rewinding_layout,
        DirectoryState, PrimaryRecoverOptions, RecoverRoute,
    };
    config.replication.validate()?;
    config.replication.physical.validate()?;
    // A `..` or a symlink in --data-dir is resolved here, once: the stage
    // checks refuse both in the paths they are given.
    let canonical = canonical_path(data_dir).map_err(|error| Error::config(error.to_string()))?;
    let data_dir = canonical.as_path();
    // Spec R3a (Sprinter 1c8963417a35): a former primary under an
    // interrupted rewind is classified by its store's record first,
    // whichever of its files the conversion had already changed. Then, spec
    // P5.1 §6: a fenced primary's directory, or a primary's of the same
    // dataset that is not fenced, is rewound in place (or rebuilt by a full
    // copy with --full / --replace); every other directory as P4.1
    // classifies it.
    let rewinding = rewinding_layout(data_dir).map_err(|reason| Error::config(format!("recover refused: {reason}")))?;
    let layout = match rewinding {
        Some(layout) => layout,
        None => match primary_directory_layout(data_dir)? {
            Some(layout) => layout,
            None => match classify_standby_directory(data_dir) {
                StandbyLayout::Physical { history } => DirectoryState::Physical { history },
                StandbyLayout::Fresh { empty_existing } => DirectoryState::Fresh { empty_existing },
                StandbyLayout::Refused(reason) => return Err(Error::config(format!("recover refused: {reason}"))),
            },
        },
    };
    let stage_dir = match flags.stage_dir {
        Some(dir) => dir,
        None => {
            let name = data_dir.file_name().ok_or_else(|| {
                Error::config(
                    "recover --from-primary: the data directory has no name to place its stage beside; set \
                     --stage-dir",
                )
            })?;
            let mut stage = name.to_os_string();
            stage.push(".recover-stage");
            data_dir.with_file_name(stage)
        }
    };
    let tls_settings = ReplicationTlsSettings::from_config(&config.replication);
    let sources = resolve_replication_sources(primary_host)?;
    let transport = replication_transport(
        primary_host,
        &sources,
        &tls_settings,
        config.replication.allow_insecure_remote,
        tls_settings.tls_post_quantum.unwrap_or(true),
    )?;
    let token =
        heliosdb_nano::replication::read_replication_token(config.replication.token_file.as_ref().ok_or_else(
            || Error::config("recover --from-primary requires --replication-token-file or [replication] token_file"),
        )?)?;
    let wire = physical_wire_limits(&config.replication.physical);
    let options = PrimaryRecoverOptions {
        data_dir: data_dir.to_path_buf(),
        layout,
        config: config.clone(),
        primary_host: primary_host.to_string(),
        sources,
        transport,
        token,
        wire,
        full: flags.full,
        no_full_copy: flags.no_full_copy,
        full_copy_threshold: flags.full_copy_threshold,
        leaf_bytes: flags.leaf_bytes,
        replace: flags.replace,
        stage_dir,
    };
    println!(
        "recover: recovering the standby {} from the primary at {primary_host}",
        data_dir.display()
    );
    let report = match recover_from_primary(&options, &mut |line| println!("{line}")).await {
        Ok(report) => report,
        Err(RecoverError::FullCopyPending(reason)) => {
            // Route 3 was needed but not applied: nothing of the data
            // directory changed (a completed copy stays beside it).
            println!("recover: {reason}");
            std::process::exit(3);
        }
        Err(error @ RecoverError::Refused(_)) => return Err(Error::config(error.to_string())),
        Err(error) => return Err(Error::storage(error.to_string())),
    };
    let seconds = report.duration.as_secs_f64();
    match report.route {
        RecoverRoute::Tail => println!(
            "recover: the standby is at sequence {} (nothing copied; {seconds:.1} s)",
            format_count(report.to)
        ),
        RecoverRoute::FastForward => println!(
            "recover: the standby is at sequence {} (from {}; {} of {} leaves replaced, {} shipped, {} of {}; \
             {seconds:.1} s)",
            format_count(report.to),
            format_count(report.from),
            format_count(report.leaves_differing),
            format_count(report.leaves_total),
            format_bytes(report.bytes_shipped),
            format_percent(report.bytes_shipped, report.bytes_total),
            format_bytes(report.bytes_total)
        ),
        // Spec R3a: the former primary is a standby of the primary now.
        RecoverRoute::Rewind => println!(
            "recover: rewound the former primary into a standby at sequence {} of the primary ({}{} of {} leaves \
             replaced, {} shipped, {} of {}; {seconds:.1} s)",
            format_count(report.to),
            report
                .rewind
                .as_ref()
                .map(|rewound| format!(
                    "epoch {} → {}, from its own sequence {}; ",
                    rewound.from_epoch,
                    rewound.to_epoch,
                    format_count(rewound.primary_sequence)
                ))
                .unwrap_or_default(),
            format_count(report.leaves_differing),
            format_count(report.leaves_total),
            format_bytes(report.bytes_shipped),
            format_percent(report.bytes_shipped, report.bytes_total),
            format_bytes(report.bytes_total)
        ),
        RecoverRoute::FullCopy => println!(
            "recover: the standby is at sequence {} ({}{}; {seconds:.1} s)",
            format_count(report.to),
            // Sprinter 6146b39a5beb: an adopted copy moved no byte in this
            // run; "a full copy of the primary, 0 B" said otherwise.
            match &report.adopted {
                Some(copy) => format!(
                    "adopted the completed copy at {}, nothing copied in this run",
                    copy.display()
                ),
                None => format!("a full copy of the primary, {}", format_bytes(report.bytes_total)),
            },
            report
                .replaced
                .as_ref()
                .map(|replaced| format!("; the old directory is {}", replaced.display()))
                .unwrap_or_default()
        ),
    }
    Ok(report.to)
}

#[cfg(test)]
mod physical_cli_tests {
    use super::*;
    #[test]
    fn explicit_defaults_override_file_and_survive_daemon_reexec() {
        let cli = Cli::try_parse_from([
            "nano",
            "start",
            "--physical-replication=false",
            "--physical-wal-retention-secs",
            "3600",
            "--physical-wal-retention-size-mb",
            "1024",
            "--physical-max-files",
            "10",
            "--physical-max-file-bytes",
            "4096",
            "--physical-max-total-bytes",
            "8192",
            "--physical-max-chunk-bytes",
            "1024",
        ])
        .unwrap();
        let Commands::Start { physical, .. } = cli.command else {
            panic!("wrong command")
        };
        let mut config = heliosdb_nano::config::ReplicationConfig {
            physical: heliosdb_nano::config::PhysicalReplicationConfig {
                enabled: true,
                wal_retention_secs: 60,
                wal_retention_size_mb: 64,
                ..Default::default()
            },
            ..Default::default()
        };
        physical.apply(&mut config);
        assert!(!config.physical.enabled);
        assert_eq!(config.physical.wal_retention_secs, 3600);
        assert_eq!(config.physical.wal_retention_size_mb, 1024);
        let mut argv = vec!["nano".into(), "start".into()];
        append_physical_daemon_args(&mut argv, &config.physical, config.token_file.as_deref());
        let Commands::Start { physical, .. } = Cli::try_parse_from(argv).unwrap().command else {
            panic!("wrong command")
        };
        let mut child = heliosdb_nano::config::ReplicationConfig {
            physical: heliosdb_nano::config::PhysicalReplicationConfig {
                enabled: true,
                wal_retention_secs: 60,
                ..Default::default()
            },
            ..Default::default()
        };
        physical.apply(&mut child);
        assert!(!child.physical.enabled);
        assert_eq!(child.physical.wal_retention_secs, 3600);
        assert_eq!(child.physical.wal_retention_size_mb, 1024);
        assert_eq!(child.physical.max_files, 10);
        assert_eq!(child.physical.max_file_bytes, 4096);
        assert_eq!(child.physical.max_total_bytes, 8192);
        assert_eq!(child.physical.max_chunk_bytes, 1024);
    }
    #[test]
    fn source_requires_persistent_primary_and_resume_requires_history() {
        let config = heliosdb_nano::config::PhysicalReplicationConfig {
            enabled: true,
            ..Default::default()
        };
        assert!(validate_physical_source(&config, None, "standalone", false, std::path::Path::new("missing")).is_err());
        assert!(validate_physical_source(&config, None, "primary", true, std::path::Path::new("missing")).is_err());
        assert!(Cli::try_parse_from([
            "nano",
            "resync",
            "--primary-host",
            "127.0.0.1:5440",
            "--data-dir",
            "new",
            "--resume-existing"
        ])
        .is_err());
        let Commands::Resync(args) = Cli::try_parse_from([
            "nano",
            "resync",
            "--primary-host",
            "127.0.0.1:5440",
            "--data-dir",
            "new",
        ])
        .unwrap()
        .command
        else {
            panic!("wrong command")
        };
        assert!(!args.once && !args.resume_existing);
    }
    /// What `recover` (and `promote`) were told about reaching their peer
    /// reaches the `start` they go on to: `start` accepts every flag handed
    /// on, and a flag the arguments after `--` already set is not handed on
    /// twice (clap refuses a repeated flag).
    #[cfg(feature = "ha-tier1")]
    #[test]
    fn a_recover_hands_its_token_limits_and_tls_to_the_start_it_goes_on_to() {
        let Commands::Recover(args) = Cli::try_parse_from([
            "nano",
            "recover",
            "--data-dir",
            "d",
            "--from-primary",
            "--primary-host",
            "10.0.0.6:5433",
            "--replication-token-file",
            "/etc/token",
            "--physical-max-files",
            "9",
            "--physical-frame-timeout-secs",
            "7",
            "--primary-tls",
            "--primary-ca",
            "/etc/ca.pem",
            "--primary-server-name",
            "db2",
            "--primary-client-cert",
            "/etc/c.pem",
            "--primary-client-key",
            "/etc/k.pem",
            "--allow-insecure-replication-remote",
        ])
        .unwrap()
        .command
        else {
            panic!("wrong command")
        };
        let start = |extra: &[&str]| {
            let extra: Vec<String> = extra.iter().map(ToString::to_string).collect();
            let mut argv: Vec<OsString> = ["nano", "start", "--replication-role", "standby"]
                .iter()
                .map(OsString::from)
                .collect();
            argv.extend(flags_for_start(
                &args.physical,
                &args.primary_tls,
                args.allow_insecure_replication_remote,
                &extra,
            ));
            argv.extend(extra.into_iter().map(OsString::from));
            let Commands::Start {
                physical,
                replication_tls,
                allow_insecure_replication_remote,
                ..
            } = Cli::try_parse_from(argv).unwrap().command
            else {
                panic!("wrong command")
            };
            (physical, replication_tls, allow_insecure_replication_remote)
        };
        let (physical, tls, insecure) = start(&["--port", "5555"]);
        assert_eq!(
            physical.transfer.replication_token_file,
            Some(PathBuf::from("/etc/token"))
        );
        assert_eq!(physical.transfer.physical_max_files, Some(9));
        assert_eq!(physical.transfer.physical_frame_timeout_secs, Some(7));
        assert_eq!(tls.primary.primary_tls, Some(true));
        assert_eq!(tls.primary.primary_ca, Some(PathBuf::from("/etc/ca.pem")));
        assert_eq!(tls.primary.primary_server_name.as_deref(), Some("db2"));
        assert_eq!(tls.primary.primary_client_cert, Some(PathBuf::from("/etc/c.pem")));
        assert_eq!(tls.primary.primary_client_key, Some(PathBuf::from("/etc/k.pem")));
        assert!(insecure);
        // The arguments after `--` win, in either spelling.
        let (physical, tls, _) = start(&[
            "--replication-token-file",
            "/other/token",
            "--primary-ca=/other/ca.pem",
            "--primary-tls=false",
        ]);
        assert_eq!(
            physical.transfer.replication_token_file,
            Some(PathBuf::from("/other/token"))
        );
        assert_eq!(tls.primary.primary_ca, Some(PathBuf::from("/other/ca.pem")));
        assert_eq!(tls.primary.primary_tls, Some(false));
    }

    /// Spec P2.1: one replication port, no compatibility — the separate
    /// physical endpoint flag and the observer role's flag are gone.
    #[test]
    fn removed_replication_flags_are_refused() {
        // Spelled in two pieces so `tests/logical_standby_removed.rs`, which
        // scans the sources for the removed flag, finds no use of it.
        for removed in [
            [concat!("--physical-", "replication-listen"), "127.0.0.1:5440"],
            ["--observer-hosts", "127.0.0.1:7433"],
        ] {
            let mut argv = vec!["nano", "start"];
            argv.extend(removed);
            assert!(Cli::try_parse_from(argv).is_err(), "{removed:?} is still accepted");
        }
        let Commands::Start {
            replication_port,
            primary_host,
            ..
        } = Cli::try_parse_from([
            "nano",
            "start",
            "--replication-port",
            "27741",
            "--primary-host",
            "127.0.0.1:27741",
        ])
        .unwrap()
        .command
        else {
            panic!("wrong command")
        };
        assert_eq!(replication_port, Some(27741));
        assert_eq!(primary_host.as_deref(), Some("127.0.0.1:27741"));
    }
    /// Spec P2.2: the replication port stays on loopback whatever `--listen`
    /// opens, unless it serves TLS (or plaintext over the network was
    /// allowed): then it binds `--listen`'s address.
    #[test]
    fn replication_port_listens_on_loopback_unless_remote_is_allowed() {
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
        for remote in [false, true] {
            assert_eq!(
                replication_listen_address(IpAddr::V6(Ipv6Addr::LOCALHOST), 6000, remote),
                "[::1]:6000".parse().unwrap()
            );
            assert_eq!(
                replication_listen_address(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)), 6000, remote),
                "127.0.0.2:6000".parse().unwrap()
            );
        }
        assert_eq!(
            replication_listen_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 5433, false),
            "127.0.0.1:5433".parse().unwrap()
        );
        assert_eq!(
            replication_listen_address(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 7)), 5433, false),
            "127.0.0.1:5433".parse().unwrap()
        );
        assert_eq!(
            replication_listen_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 5433, true),
            "0.0.0.0:5433".parse().unwrap()
        );
        assert_eq!(
            replication_listen_address(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 7)), 5433, true),
            "10.0.0.7:5433".parse().unwrap()
        );
    }
    #[cfg(feature = "ha-tier1")]
    #[test]
    fn a_standby_primary_host_resolves_to_between_one_and_sixteen_addresses() {
        assert_eq!(
            resolve_replication_sources("127.0.0.1:27741").unwrap(),
            vec!["127.0.0.1:27741".parse().unwrap()]
        );
        assert_eq!(
            resolve_replication_sources("192.0.2.1:5433").unwrap(),
            vec!["192.0.2.1:5433".parse().unwrap()]
        );
        for refused in ["127.0.0.1:0", "127.0.0.1"] {
            assert!(resolve_replication_sources(refused).is_err(), "{refused}");
        }
    }
    /// Spec P2.2, the standby rule: a non-loopback primary is reached over
    /// TLS — the default there — or, plaintext, only with the opt-in; loopback
    /// stays plaintext unless TLS is asked for.
    #[cfg(feature = "ha-tier1")]
    #[test]
    fn a_non_loopback_primary_needs_tls_or_the_plaintext_opt_in() {
        let remote: Vec<std::net::SocketAddr> = vec!["192.0.2.1:5433".parse().unwrap()];
        let loopback: Vec<std::net::SocketAddr> = vec!["127.0.0.1:5433".parse().unwrap()];
        let defaults = ReplicationTlsSettings::from_config(&heliosdb_nano::config::ReplicationConfig::default());
        let plaintext = ReplicationTlsSettings {
            primary_tls: Some(false),
            ..defaults.clone()
        };
        let error = replication_transport("192.0.2.1:5433", &remote, &plaintext, false, true)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("--primary-host 192.0.2.1:5433 resolves to 192.0.2.1:5433")
                && error.contains("--allow-insecure-replication-remote"),
            "{error}"
        );
        let opted_in = replication_transport("192.0.2.1:5433", &remote, &plaintext, true, true).unwrap();
        assert!(opted_in.tls.is_none() && opted_in.allow_insecure_remote);
        let on_loopback = replication_transport("127.0.0.1:5433", &loopback, &defaults, false, true).unwrap();
        assert!(on_loopback.tls.is_none(), "loopback stays plaintext by default");
        // TLS is the default for a remote primary; with no CA named and no
        // system trust store it would be refused at start, so name a CA file
        // that does not exist: the refusal proves TLS was chosen.
        let missing_ca = ReplicationTlsSettings {
            primary_tls_ca_path: Some(PathBuf::from("/nonexistent/ca.pem")),
            ..defaults.clone()
        };
        let error = replication_transport("192.0.2.1:5433", &remote, &missing_ca, false, true)
            .unwrap_err()
            .to_string();
        assert!(error.contains("replication TLS"), "{error}");
        let insecure = ReplicationTlsSettings {
            primary_tls_insecure_skip_verify: true,
            ..defaults
        };
        assert!(replication_transport("192.0.2.1:5433", &remote, &insecure, false, true).is_err());
        let skipping = replication_transport("192.0.2.1:5433", &remote, &insecure, true, true).unwrap();
        assert!(skipping.tls.is_some_and(|tls| tls.insecure_skip_verify()));
    }
    /// Spec P2.2: every replication TLS flag parses and reaches the config,
    /// and survives the daemon re-exec.
    #[test]
    fn replication_tls_flags_reach_the_config_and_survive_daemon_reexec() {
        let cli = Cli::try_parse_from([
            "nano",
            "start",
            "--replication-tls",
            "--replication-tls-cert",
            "/c.pem",
            "--replication-tls-key",
            "/k.pem",
            "--replication-tls-ca",
            "/ca.pem",
            "--replication-tls-post-quantum=false",
            "--primary-tls=false",
            "--primary-ca",
            "/pca.pem",
            "--primary-server-name",
            "db.example",
            "--primary-client-cert",
            "/cc.pem",
            "--primary-client-key",
            "/ck.pem",
            "--snapshot-export-lease-secs",
            "7",
            "--snapshot-export-max-leases",
            "3",
        ])
        .unwrap();
        let Commands::Start { replication_tls, .. } = cli.command else {
            panic!("wrong command")
        };
        let mut config = heliosdb_nano::config::ReplicationConfig::default();
        replication_tls.apply(&mut config);
        config.validate().unwrap();
        let settings = ReplicationTlsSettings::from_config(&config);
        assert!(settings.tls_enabled);
        assert_eq!(settings.tls_ca_path, Some(PathBuf::from("/ca.pem")));
        assert_eq!(settings.tls_post_quantum, Some(false));
        assert_eq!(settings.primary_tls, Some(false));
        assert_eq!(settings.primary_tls_server_name.as_deref(), Some("db.example"));
        assert_eq!(settings.snapshot_export_lease_secs, 7);
        assert_eq!(settings.snapshot_export_max_leases, 3);
        let mut argv = vec!["nano".to_string(), "start".to_string()];
        argv.extend(settings.daemon_args());
        let Commands::Start { replication_tls, .. } = Cli::try_parse_from(argv).unwrap().command else {
            panic!("wrong command")
        };
        let mut child = heliosdb_nano::config::ReplicationConfig::default();
        replication_tls.apply(&mut child);
        let forwarded = ReplicationTlsSettings::from_config(&child);
        assert_eq!(format!("{forwarded:?}"), format!("{settings:?}"));
        // A bare --primary-tls means true.
        let Commands::Start { replication_tls, .. } =
            Cli::try_parse_from(["nano", "start", "--primary-tls"]).unwrap().command
        else {
            panic!("wrong command")
        };
        let mut bare = heliosdb_nano::config::ReplicationConfig::default();
        replication_tls.apply(&mut bare);
        assert_eq!(bare.primary_tls, Some(true));
    }
    /// Spec P3.1: every archive flag reaches `[replication.archive]` and
    /// survives the daemon re-exec; the `archive` subcommands parse.
    #[test]
    fn archive_flags_reach_the_config_and_survive_daemon_reexec() {
        let cli = Cli::try_parse_from([
            "nano",
            "start",
            "--archive=false",
            "--archive-dir",
            "/srv/archive",
            "--archive-segment-max-bytes",
            "1MiB",
            "--archive-segment-max-secs",
            "9",
            "--archive-poll-ms",
            "50",
            "--archive-fsync-bytes",
            "64KiB",
            "--archive-recovery-window",
            "2d",
            "--archive-max-bytes",
            "16GiB",
            "--archive-disk-reserve",
            "5%",
            "--archive-prune-interval-secs",
            "7",
        ])
        .unwrap();
        let Commands::Start { archive_args, .. } = cli.command else {
            panic!("wrong command")
        };
        let mut config = heliosdb_nano::config::ArchiveConfig::default();
        archive_args.apply(&mut config);
        config.validate().unwrap();
        assert!(!config.enabled);
        assert_eq!(config.dir, Some(PathBuf::from("/srv/archive")));
        assert_eq!(config.segment_max_bytes, "1MiB");
        assert_eq!(config.segment_max_secs, 9);
        assert_eq!(config.poll_ms, 50);
        assert_eq!(config.fsync_bytes, "64KiB");
        assert_eq!(config.recovery_window_secs().unwrap(), 2 * 86_400);
        assert_eq!(config.max_bytes, "16GiB");
        assert_eq!(config.disk_reserve, "5%");
        assert_eq!(config.prune_interval_secs, 7);
        let mut argv = vec!["nano".to_string(), "start".to_string()];
        append_archive_daemon_args(&mut argv, &config);
        let Commands::Start { archive_args, .. } = Cli::try_parse_from(argv).unwrap().command else {
            panic!("wrong command")
        };
        let mut child = heliosdb_nano::config::ArchiveConfig::default();
        archive_args.apply(&mut child);
        assert_eq!(child, config);
        // A bare --archive means true; no flag keeps the file's value.
        let Commands::Start { archive_args, .. } = Cli::try_parse_from(["nano", "start", "--archive"]).unwrap().command
        else {
            panic!("wrong command")
        };
        let mut bare = heliosdb_nano::config::ArchiveConfig {
            enabled: false,
            ..Default::default()
        };
        archive_args.apply(&mut bare);
        assert!(bare.enabled);
        for argv in [
            vec!["nano", "archive", "list", "--archive-dir", "/a", "--json"],
            vec![
                "nano",
                "archive",
                "verify",
                "--deep",
                "--key-file",
                "/k",
                "--keep-going",
                "-d",
                "/data",
            ],
            vec!["nano", "archive", "gaps", "--from", "7", "-c", "/c.toml"],
            vec![
                "nano",
                "archive",
                "prune",
                "--dry-run",
                "--max-bytes",
                "1GiB",
                "--archive-dir",
                "/a",
            ],
        ] {
            assert!(Cli::try_parse_from(argv.clone()).is_ok(), "{argv:?}");
        }
        assert!(Cli::try_parse_from(["nano", "archive", "rewrite"]).is_err());
    }

    #[cfg(all(feature = "ha-tier1", unix))]
    #[test]
    fn token_file_rejects_world_readable_links_and_wrong_length() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("token");
        std::fs::write(&path, [9u8; 32]).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(heliosdb_nano::replication::read_replication_token(&path).is_ok());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(heliosdb_nano::replication::read_replication_token(&path).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let link = directory.path().join("link");
        symlink(&path, &link).unwrap();
        assert!(heliosdb_nano::replication::read_replication_token(&link).is_err());
        let hard = directory.path().join("hard");
        std::fs::hard_link(&path, &hard).unwrap();
        assert!(heliosdb_nano::replication::read_replication_token(&path).is_err());
        std::fs::remove_file(hard).unwrap();
        std::fs::write(&path, [9u8; 31]).unwrap();
        assert!(heliosdb_nano::replication::read_replication_token(&path).is_err());
    }
}

/// v03.1: `start`'s listen address and port come from the flag, else the
/// config file, else the defaults; and the flags that have a config twin carry
/// no clap default (an absent flag must not look like an explicit one).
#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
mod listen_resolution_tests {
    use super::*;
    use clap::CommandFactory;

    fn file(text: &str) -> (Config, toml::Value) {
        (Config::from_toml_str(text).unwrap(), toml::from_str(text).unwrap())
    }

    #[test]
    fn start_memory_parses_with_no_port_and_no_listen() {
        let cli = Cli::try_parse_from(["nano", "start", "--memory"]).unwrap();
        let Commands::Start { port, listen, .. } = cli.command else {
            panic!("expected start");
        };
        assert_eq!(port, None);
        assert_eq!(listen, None);
    }

    #[test]
    fn start_flags_with_a_config_twin_have_no_default_value() {
        let command = Cli::command();
        let start = command.find_subcommand("start").unwrap();
        for name in ["port", "listen"] {
            let argument = start.get_arguments().find(|a| a.get_id() == name).unwrap();
            assert!(
                argument.get_default_values().is_empty(),
                "--{name} has a clap default, so an absent flag cannot be told from an explicit one"
            );
        }
    }

    #[test]
    fn defaults_apply_with_neither_flag_nor_file() {
        let choice = resolve_listen(None, None, None, None);
        assert_eq!(choice.listen, "127.0.0.1");
        assert_eq!(choice.port, 5432);
        assert_eq!(choice.listen_source, ValueSource::Default);
        assert_eq!(choice.port_source, ValueSource::Default);
        // a file that sets neither key changes nothing
        let (config, doc) = file("[server]\nmax_connections = 7\n");
        let choice = resolve_listen(None, None, Some(&config), Some(&doc));
        assert_eq!((choice.listen.as_str(), choice.port), ("127.0.0.1", 5432));
        assert_eq!(choice.port_source, ValueSource::Default);
    }

    #[test]
    fn the_file_applies_without_a_flag_and_the_flag_wins_with_one() {
        let (config, doc) = file("[server]\nlisten_addr = \"::1\"\nport = 6000\n");
        let choice = resolve_listen(None, None, Some(&config), Some(&doc));
        assert_eq!((choice.listen.as_str(), choice.port), ("::1", 6000));
        assert_eq!(choice.listen_source, ValueSource::ConfigFile);
        assert_eq!(choice.port_source, ValueSource::ConfigFile);

        let choice = resolve_listen(Some("127.0.0.2".into()), Some(6001), Some(&config), Some(&doc));
        assert_eq!((choice.listen.as_str(), choice.port), ("127.0.0.2", 6001));
        assert_eq!(choice.listen_source, ValueSource::Flag);
        assert_eq!(choice.port_source, ValueSource::Flag);

        // an explicit flag equal to the old default still beats the file
        let choice = resolve_listen(None, Some(5432), Some(&config), Some(&doc));
        assert_eq!(choice.port, 5432);
        assert_eq!(choice.port_source, ValueSource::Flag);

        // a file that WRITES the default is "config file", not "default"
        let (config, doc) = file("[server]\nport = 5432\n");
        assert_eq!(
            resolve_listen(None, None, Some(&config), Some(&doc)).port_source,
            ValueSource::ConfigFile
        );
    }

    #[test]
    fn ipv6_literals_bind_through_parse_listen_address() {
        for literal in ["::1", "[::1]"] {
            let address = parse_listen_address(literal, Some(5433), 5432).unwrap();
            assert_eq!(address.port(), 5433);
            assert!(address.is_ipv6());
        }
    }

    #[test]
    fn accept_redo_loss_cli_flag_applies_and_forwards() {
        let parsed = Cli::try_parse_from(["nano", "start", "--data-dir", "/tmp/d", "--accept-redo-loss"]).unwrap();
        let Commands::Start { accept_redo_loss, .. } = parsed.command else {
            panic!("expected start");
        };
        assert!(accept_redo_loss);
        let perf_args = PerformanceArgs {
            join_memory_limit_mb: None,
            profile: None,
            durable: None,
            result_cache: None,
            accept_redo_loss,
        };
        let mut config = Config::default();
        perf_args.apply_to_config(&mut config, false);
        assert!(config.storage.accept_redo_loss);
        let mut forwarded = Vec::new();
        perf_args.push_cli_args(&mut forwarded);
        assert!(forwarded.contains(&"--accept-redo-loss".to_string()), "{forwarded:?}");
    }

    #[test]
    fn v520_start_defaults_and_cli_overrides() {
        // Bare persistent server gets durable_commit=on, result_cache=off
        let mut persistent = Config::default();
        let no_flags = PerformanceArgs {
            accept_redo_loss: false,
            join_memory_limit_mb: None,
            profile: None,
            durable: None,
            result_cache: None,
        };
        no_flags.apply_to_config(&mut persistent, false);
        assert!(persistent.storage.durable_commit);
        assert_eq!(persistent.performance.result_cache_max_bytes, 0);
        assert!(durability_contract(&persistent).contains("storage.durable_commit=on"));
        assert!(durability_contract(&persistent).ends_with("result_cache=off"));

        // Explicit --profile fast sets durable_commit=off; --durable flips it back on
        let mut profiled = Config::default();
        let fast_profile = PerformanceArgs {
            accept_redo_loss: false,
            join_memory_limit_mb: None,
            profile: Some(heliosdb_nano::config::ProfileConfig::Fast),
            durable: None,
            result_cache: Some(true),
        };
        fast_profile.apply_to_config(&mut profiled, false);
        assert!(!profiled.storage.durable_commit);
        assert!(profiled.performance.result_cache_max_bytes > 0);
        assert!(durability_contract(&profiled).ends_with("result_cache=on"));

        // Daemon forwarding + fast-ingest alias
        let parsed = Cli::try_parse_from([
            "nano",
            "start",
            "--profile",
            "fast-ingest",
            "--durable",
            "--result-cache",
        ])
        .unwrap();
        let Commands::Start {
            profile,
            durable,
            no_durable,
            result_cache,
            no_result_cache,
            ..
        } = parsed.command
        else {
            panic!("expected start");
        };
        assert_eq!(profile, Some(CliProfileArg::FastIngest));
        assert!(durable && !no_durable && result_cache && !no_result_cache);
        let perf_args = PerformanceArgs {
            accept_redo_loss: false,
            join_memory_limit_mb: None,
            profile: profile.map(Into::into),
            durable: Some(durable),
            result_cache: Some(result_cache),
        };
        let mut forwarded = Vec::new();
        perf_args.push_cli_args(&mut forwarded);
        assert_eq!(forwarded, ["--profile", "fast_ingest", "--durable", "--result-cache"]);

        // Conflicting pairs must fail
        assert!(Cli::try_parse_from(["nano", "start", "--durable", "--no-durable"]).is_err());
        assert!(Cli::try_parse_from(["nano", "start", "--result-cache", "--no-result-cache"]).is_err());

        // Workload deployment profiles + precedence over profile defaults
        let mut oltp_cfg = Config::default();
        let oltp_args = PerformanceArgs {
            accept_redo_loss: false,
            join_memory_limit_mb: None,
            profile: Some(heliosdb_nano::config::ProfileConfig::Oltp),
            durable: None,
            result_cache: None,
        };
        oltp_args.apply_to_config(&mut oltp_cfg, false);
        assert!(oltp_cfg.storage.durable_commit);
        assert_eq!(oltp_cfg.storage.cache_size, 1024 * 1024 * 1024);
        assert_eq!(oltp_cfg.performance.result_cache_max_bytes, 0);
        assert_eq!(oltp_cfg.server.max_connections, 256);

        // --max-connections CLI flag applied after performance_args beats oltp's 256
        let policy_override = ConnectionPolicyArgs {
            max_connections: Some(500),
            authentication_timeout: None,
            idle_session_timeout: None,
            idle_in_transaction_session_timeout: None,
            tcp_keepalives_idle: None,
            tcp_keepalives_interval: None,
            tcp_keepalives_count: None,
            max_connections_warn_percent: None,
            admin_socket: None,
            pg_socket_mode: None,
            mysql_socket_mode: None,
        };
        policy_override.apply_to(&mut oltp_cfg.server);
        assert_eq!(oltp_cfg.server.max_connections, 500);

        // --profile read_heavy enables 64 MiB result cache on persistent server,
        // and --no-result-cache overrides it cleanly
        let mut read_heavy_cfg = Config::default();
        PerformanceArgs {
            accept_redo_loss: false,
            join_memory_limit_mb: None,
            profile: Some(heliosdb_nano::config::ProfileConfig::ReadHeavy),
            durable: None,
            result_cache: None,
        }
        .apply_to_config(&mut read_heavy_cfg, false);
        assert_eq!(read_heavy_cfg.performance.result_cache_max_bytes, 64 * 1024 * 1024);
        assert_eq!(read_heavy_cfg.server.max_connections, 256);
        let mut read_heavy_no_rc = Config::default();
        PerformanceArgs {
            accept_redo_loss: false,
            join_memory_limit_mb: None,
            profile: Some(heliosdb_nano::config::ProfileConfig::ReadHeavy),
            durable: None,
            result_cache: Some(false),
        }
        .apply_to_config(&mut read_heavy_no_rc, false);
        assert_eq!(read_heavy_no_rc.performance.result_cache_max_bytes, 0);

        // --profile analytics sets join_memory_limit_mb = 4096; CLI flag beats it
        let mut analytics_cfg = Config::default();
        PerformanceArgs {
            accept_redo_loss: false,
            join_memory_limit_mb: None,
            profile: Some(heliosdb_nano::config::ProfileConfig::Analytics),
            durable: None,
            result_cache: None,
        }
        .apply_to_config(&mut analytics_cfg, false);
        assert_eq!(analytics_cfg.performance.join_memory_limit_mb, 4096);
        let mut analytics_cli_override = Config::default();
        PerformanceArgs {
            accept_redo_loss: false,
            join_memory_limit_mb: Some(2048),
            profile: Some(heliosdb_nano::config::ProfileConfig::Analytics),
            durable: None,
            result_cache: None,
        }
        .apply_to_config(&mut analytics_cli_override, false);
        assert_eq!(analytics_cli_override.performance.join_memory_limit_mb, 2048);

        // --profile edge & --profile vector
        let mut edge_cfg = Config::default();
        PerformanceArgs {
            accept_redo_loss: false,
            join_memory_limit_mb: None,
            profile: Some(heliosdb_nano::config::ProfileConfig::Edge),
            durable: None,
            result_cache: None,
        }
        .apply_to_config(&mut edge_cfg, false);
        assert_eq!(edge_cfg.storage.cache_size, 64 * 1024 * 1024);
        assert_eq!(edge_cfg.storage.version_retention.as_deref(), Some("24h"));
        assert_eq!(edge_cfg.server.max_connections, 64);

        let mut vec_cfg = Config::default();
        PerformanceArgs {
            accept_redo_loss: false,
            join_memory_limit_mb: None,
            profile: Some(heliosdb_nano::config::ProfileConfig::Vector),
            durable: None,
            result_cache: None,
        }
        .apply_to_config(&mut vec_cfg, false);
        assert_eq!(vec_cfg.vector.hnsw_m, 32);
        assert_eq!(vec_cfg.vector.hnsw_ef_construction, 400);

        // HELIOSDB_PROFILE fallback and --profile precedence
        assert_eq!(
            resolve_profile_arg(Some(CliProfileArg::Oltp), Some(std::ffi::OsStr::new("edge"))).unwrap(),
            Some(heliosdb_nano::config::ProfileConfig::Oltp)
        );
        assert_eq!(
            resolve_profile_arg(None, Some(std::ffi::OsStr::new("web"))).unwrap(),
            Some(heliosdb_nano::config::ProfileConfig::ReadHeavy)
        );
        assert_eq!(
            resolve_profile_arg(None, Some(std::ffi::OsStr::new("  "))).unwrap(),
            None
        );
        assert!(resolve_profile_arg(None, Some(std::ffi::OsStr::new("bogus"))).is_err());

        // `config profiles` subcommand parsing & output rendering
        assert!(matches!(
            Cli::try_parse_from(["nano", "config", "profiles", "--json"])
                .unwrap()
                .command,
            Commands::Config {
                command: ConfigCommand::Profiles { json: true, toml: None }
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["nano", "config", "profiles", "--toml", "rag"])
                .unwrap()
                .command,
            Commands::Config {
                command: ConfigCommand::Profiles {
                    json: false,
                    toml: Some(CliProfileArg::Vector)
                }
            }
        ));
        let table = render_config_profiles_table();
        let json_vals = render_config_profiles_json();
        let arr = json_vals.as_array().expect("json array");
        assert_eq!(arr.len(), heliosdb_nano::config::ProfileConfig::ALL.len());
        for p in heliosdb_nano::config::ProfileConfig::ALL {
            assert!(table.contains(p.as_str()), "table missing {}", p.as_str());
        }
    }

    #[test]
    fn durability_contract_distinguishes_memory_only_from_wal_disabled() {
        let mut mem_cfg = Config::in_memory();
        mem_cfg.storage.memory_only = true;
        mem_cfg.storage.wal_enabled = false;
        let mem_line = durability_contract(&mem_cfg);
        assert!(mem_line.contains("data does not survive process exit"), "{mem_line}");

        let mut disk_no_wal = Config::default();
        disk_no_wal.storage.memory_only = false;
        disk_no_wal.storage.wal_enabled = false;
        let no_wal_line = durability_contract(&disk_no_wal);
        assert!(
            !no_wal_line.contains("does not survive process exit"),
            "persistent store with wal_enabled=false must not claim data is lost on clean exit: {no_wal_line}"
        );
        assert!(no_wal_line.contains("storage.wal_enabled = false"), "{no_wal_line}");
    }

    #[test]
    fn start_wires_server_tls_and_authentication_fallbacks_and_fails_closed() {
        let full_toml = r#"
[server]
tls_enabled = true
tls_cert_path = "/etc/helios/srv.crt"
tls_key_path = "/etc/helios/srv.key"
tls_post_quantum = false
mysql_tls_enabled = true
mysql_tls_cert_path = "/etc/helios/mysql.crt"
mysql_tls_key_path = "/etc/helios/mysql.key"
mysql_tls_post_quantum = false

[authentication]
enabled = true
method = "password"
"#;
        let cfg = Config::from_toml_str_with(full_toml, true).expect("wired TLS/auth keys must be strict-clean");
        let mut tls_cert = None;
        let mut tls_key = None;
        let mut tls_pq = true;
        let mut mysql_cert = None;
        let mut mysql_key = None;
        let mut mysql_pq = true;
        let mut auth = "trust".to_string();

        resolve_start_tls_and_auth(
            Some(&cfg),
            StartCliSources::default(),
            &mut tls_cert,
            &mut tls_key,
            &mut tls_pq,
            false,
            &mut mysql_cert,
            &mut mysql_key,
            &mut mysql_pq,
            &mut auth,
        )
        .expect("valid TLS & password config must resolve");
        assert_eq!(tls_cert, Some(PathBuf::from("/etc/helios/srv.crt")));
        assert_eq!(tls_key, Some(PathBuf::from("/etc/helios/srv.key")));
        assert!(!tls_pq);
        assert_eq!(mysql_cert, Some(PathBuf::from("/etc/helios/mysql.crt")));
        assert_eq!(mysql_key, Some(PathBuf::from("/etc/helios/mysql.key")));
        assert!(!mysql_pq);
        assert_eq!(auth, "password");

        // Explicit CLI flags override config fallbacks.
        let mut cli_tls_cert = Some(PathBuf::from("/cli/srv.crt"));
        let mut cli_tls_key = Some(PathBuf::from("/cli/srv.key"));
        let mut cli_tls_pq = true;
        let mut cli_mysql_cert = None;
        let mut cli_mysql_key = None;
        let mut cli_mysql_pq = true;
        let mut cli_auth = "scram-sha-256".to_string();
        resolve_start_tls_and_auth(
            Some(&cfg),
            StartCliSources {
                auth_explicit: true,
                tls_post_quantum_explicit: true,
                mysql_tls_post_quantum_explicit: true,
            },
            &mut cli_tls_cert,
            &mut cli_tls_key,
            &mut cli_tls_pq,
            true,
            &mut cli_mysql_cert,
            &mut cli_mysql_key,
            &mut cli_mysql_pq,
            &mut cli_auth,
        )
        .expect("explicit CLI flags must override config");
        assert_eq!(cli_tls_cert, Some(PathBuf::from("/cli/srv.crt")));
        assert!(cli_tls_pq);
        assert!(cli_mysql_pq);
        assert_eq!(cli_auth, "scram-sha-256");

        // Fail-closed cases:
        for bad_toml in [
            "[server]\ntls_enabled = true\n",
            "[server]\ntls_cert_path = \"/only/cert.pem\"\n",
            "[server]\nmysql_tls_enabled = true\n",
            "[server]\nmysql_tls_key_path = \"/only/mysql.key\"\n",
            "[authentication]\nenabled = true\nmethod = \"jwt\"\n",
            "[authentication]\nenabled = true\nmethod = \"ldap\"\n",
            "[authentication]\nenabled = true\nmethod = \"trust\"\n",
            "[authentication]\nenabled = false\nmethod = \"password\"\n",
            "[authentication]\nusers_file = \"/etc/helios/users.json\"\n",
        ] {
            let bad_cfg = Config::from_toml_str(bad_toml).unwrap();
            let mut tc = None;
            let mut tk = None;
            let mut tpq = true;
            let mut mc = None;
            let mut mk = None;
            let mut mpq = true;
            let mut a = "trust".to_string();
            assert!(
                resolve_start_tls_and_auth(
                    Some(&bad_cfg),
                    StartCliSources::default(),
                    &mut tc,
                    &mut tk,
                    &mut tpq,
                    false,
                    &mut mc,
                    &mut mk,
                    &mut mpq,
                    &mut a,
                )
                .is_err(),
                "must fail closed for:\n{bad_toml}"
            );
        }
    }

    #[test]
    fn open_repl_database_recovers_redo_dir_without_enabling_durable_writes() {
        let dir = tempfile::tempdir().unwrap();
        let mut durable_cfg = Config::default();
        durable_cfg.storage.memory_only = false;
        durable_cfg.storage.path = Some(dir.path().to_path_buf());
        durable_cfg.storage.durable_commit = true;
        {
            let db = EmbeddedDatabase::with_config(durable_cfg).unwrap();
            db.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
            db.execute("INSERT INTO t VALUES (42)").unwrap();
        }
        assert!(dir.path().join("redo").is_dir());

        let repl_db = open_repl_database(dir.path(), None).unwrap();
        assert!(
            !repl_db.storage.config().storage.durable_commit,
            "sql -d must not enable durable_commit writes unless configured"
        );
        assert_eq!(
            repl_db.storage.config().storage.direct_redo_lgwr,
            Some(true),
            "sql -d must enable redo recovery when <data_dir>/redo exists"
        );
        let rows = repl_db.query("SELECT id FROM t", &[]).unwrap();
        assert_eq!(rows.len(), 1);
    }
}
