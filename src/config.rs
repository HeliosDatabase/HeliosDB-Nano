//! Configuration for HeliosDB Lite
//!
//! This module provides comprehensive configuration options for the database.
//! Configuration can be loaded from TOML files or constructed programmatically.
//!
//! # Configuration Sections
//!
//! - [`StorageConfig`] - Database path, WAL, compression, caching
//! - [`EncryptionConfig`] - Encryption at rest with AES-256-GCM
//! - [`ServerConfig`] - Network settings, TLS, connection limits
//! - [`SessionConfig`] - Session timeouts and per-user limits
//! - [`LockConfig`] - Lock acquisition timeouts, deadlock detection
//! - [`DumpConfig`] - Backup scheduling and compression
//! - [`VectorConfig`] - Vector index settings (HNSW, PQ)
//!
//! # Example: TOML Configuration
//!
//! ```toml
//! [storage]
//! path = "./data"
//! memory_only = false
//! wal_enabled = true
//! compression = "Zstd"
//!
//! [server]
//! listen_addr = "0.0.0.0"
//! port = 5432
//! max_connections = 100
//!
//! [session]
//! timeout_secs = 3600
//! max_sessions_per_user = 10
//! ```
//!
//! # Example: Programmatic Configuration
//!
//! ```rust
//! use heliosdb_nano::Config;
//!
//! // In-memory database
//! let config = Config::in_memory();
//!
//! // Load from file
//! // let config = Config::from_file("heliosdb.toml")?;
//! ```

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Database configuration
///
/// The main configuration struct for HeliosDB Lite. All configuration
/// sections use sensible defaults and can be customized individually.
///
/// # Loading Configuration
///
/// ```rust,no_run
/// use heliosdb_nano::Config;
///
/// // Default configuration with file-based storage
/// let config = Config::default();
///
/// // In-memory database (for testing)
/// let config = Config::in_memory();
///
/// // Load from TOML file
/// let config = Config::from_file("heliosdb.toml")?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// # Validation
///
/// Call [`validate()`](Config::validate) to check all configuration values
/// before using the configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// Named settings bundle: "safe" | "balanced" | "fast" | "agent" (D3/D6).
    ///
    /// Applied by [`Config::from_file`] / [`Config::from_toml_str`] after the
    /// file is parsed: the profile fills in the bundled storage fields
    /// (`wal_sync_mode`, `time_travel_enabled`, `durable_commit`) **only when
    /// the file does not set them explicitly** — an explicit per-field value
    /// in the file always wins over the profile.
    ///
    /// Must be the first field so TOML serialization emits the scalar before
    /// any `[section]` tables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<ProfileConfig>,
    /// Refuse a config file that carries unknown keys, unknown sections or
    /// keys that have no effect, instead of warning about them (v03.4). Opt-in;
    /// `start --strict-config` asks for the same. A top-level scalar, so it
    /// must come before the first `[section]` in the file.
    #[serde(default, skip_serializing_if = "is_false")]
    pub strict_config: bool,
    /// Storage configuration
    #[serde(default)]
    pub storage: StorageConfig,
    /// Encryption configuration
    #[serde(default)]
    pub encryption: EncryptionConfig,
    /// Server configuration
    #[serde(default)]
    pub server: ServerConfig,
    /// Native WAL replication settings (CLI flags override these values).
    #[serde(default)]
    pub replication: ReplicationConfig,
    /// Performance configuration
    #[serde(default)]
    pub performance: PerformanceConfig,
    /// Audit configuration (off unless `[audit] enabled = true`)
    #[serde(default = "crate::audit::AuditConfig::disabled")]
    pub audit: crate::audit::AuditConfig,
    /// Optimizer configuration (v2.1)
    #[serde(default)]
    pub optimizer: OptimizerConfig,
    /// Authentication configuration (v2.1)
    #[serde(default)]
    pub authentication: AuthenticationConfig,
    /// Compression configuration (v2.1)
    #[serde(default)]
    pub compression: CompressionConfig,
    /// Materialized view configuration (v2.1)
    #[serde(default)]
    pub materialized_views: MaterializedViewConfig,
    /// Vector index configuration (v2.1)
    #[serde(default)]
    pub vector: VectorConfig,
    /// Session configuration (v3.1.0)
    #[serde(default)]
    pub session: SessionConfig,
    /// Lock configuration (v3.1.0)
    #[serde(default)]
    pub locks: LockConfig,
    /// PL/pgSQL routine execution limits (`[procedural]`)
    #[serde(default)]
    pub procedural: ProceduralConfig,
    /// Dump and online backup configuration (`[dump]` or `[backup]`)
    #[serde(default, alias = "backup")]
    pub dump: DumpConfig,
    /// Resource quota configuration (v3.1.0)
    #[serde(default)]
    pub resource_quotas: ResourceQuotaConfig,
    /// BaaS REST API configuration (v3.2.0)
    #[serde(default)]
    pub api: ApiConfig,
    /// Monitoring: who may read `GET /metrics`.
    #[serde(default)]
    pub observability: ObservabilityConfig,
    /// MCP server: the role it runs as, its tokens, policy and caps (`[mcp]`)
    #[serde(default)]
    pub mcp: McpConfig,
    /// Interactive REPL / developer shell preferences (`[repl]`)
    #[serde(default)]
    pub repl: ReplSectionConfig,
    /// Configured AI model providers (`[ai]`, none built in by default)
    #[serde(default)]
    pub ai: crate::ai::AiConfig,
    /// Shard-node identity, `NSHRD001` range moves, and automatic rebalancer (`[shard]`)
    #[serde(default)]
    pub shard: ShardConfig,
    /// Security & filesystem sandbox settings (`[security]`)
    #[serde(default)]
    pub security: SecurityConfig,
    /// Dotted `"section.key"` paths explicitly set in the loaded TOML document.
    #[serde(skip)]
    pub explicit_config_paths: Vec<String>,
}

/// Security & filesystem sandbox configuration (`[security]`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct SecurityConfig {
    /// Allowed directories for server-side `COPY ... FROM '/path'` and `COPY ... TO '/path'`.
    /// Empty (default) refuses all server-side file `COPY` statements with SQLSTATE `42501`.
    pub copy_server_allowed_dirs: Vec<PathBuf>,
}

/// Known peer primary endpoint for automatic shard rebalancing (`[[shard.peers]]`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ShardPeerConfig {
    /// Peer shard identifier (`1..=63` of `[A-Za-z0-9_.-]`).
    pub shard_id: String,
    /// PostgreSQL wire endpoint (`host:port`) or HTTP endpoint for coordinator status/SQL.
    pub sql_addr: String,
    /// `NSHRD001` move listener endpoint (`host:port`).
    pub move_addr: String,
    /// Optional HTTP `/ready` endpoint (`host:port`) when HTTP runs on a separate port.
    pub http_addr: Option<String>,
}

fn default_shard_max_concurrent_moves() -> usize {
    1
}

fn default_shard_drop_retention_secs() -> u64 {
    86_400
}

fn default_shard_move_batch_rows() -> usize {
    1_000
}

fn default_shard_rebalance_interval_secs() -> u64 {
    60
}

fn default_shard_rebalance_imbalance_percent() -> u8 {
    15
}

fn default_shard_rebalance_metric() -> String {
    "bytes".to_string()
}

fn default_shard_rebalance_max_batch_slots() -> u16 {
    512
}

/// `[shard]`: cluster/shard identity assertions, online slot-range move listener,
/// and automatic rebalancer settings.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ShardConfig {
    /// Expected cluster UUID (validated against `shard:identity` at open).
    pub cluster_id: Option<String>,
    /// Expected shard identifier (validated against `shard:identity` at open).
    pub shard_id: Option<String>,
    /// Optional explicit node UUID (validated against `NANO-NODE.json`).
    pub node_id: Option<String>,
    /// Dedicated `NSHRD001` listener bind address (`host:port`).
    pub move_listen: Option<String>,
    /// Path to 32-byte owner-only cluster move token file.
    pub move_token_file: Option<PathBuf>,
    /// Require TLS on the `NSHRD001` move listener and client dialer.
    pub move_tls_enabled: bool,
    /// PEM server/client certificate path for `NSHRD001` TLS.
    pub move_tls_cert_path: Option<PathBuf>,
    /// PEM private key path for `NSHRD001` TLS.
    pub move_tls_key_path: Option<PathBuf>,
    /// PEM CA bundle path for `NSHRD001` mutual TLS.
    pub move_tls_ca_path: Option<PathBuf>,
    /// Allow plaintext `NSHRD001` connections to non-loopback peers (testing only).
    pub allow_insecure_remote: bool,
    /// Maximum concurrent range moves per node (default `1`).
    #[serde(default = "default_shard_max_concurrent_moves")]
    pub max_concurrent_moves: usize,
    /// Seconds a retained range must age after handover before unforced `DROP SHARD RANGE`.
    #[serde(default = "default_shard_drop_retention_secs", alias = "drop_retention")]
    pub drop_retention_secs: u64,
    /// Snapshot rows streamed per `NSHRD001` `Rows` frame.
    #[serde(default = "default_shard_move_batch_rows")]
    pub move_batch_rows: usize,
    /// Copy throttle in bytes per second (`0` = unlimited). Reloadable.
    #[serde(alias = "move_copy_rate_bytes_per_sec")]
    pub move_copy_rate: u64,
    /// Decode and verify every sharded-table write group in `WriteGate`. Reloadable.
    pub verify_write_groups: bool,
    /// Enable automatic slot-range rebalancing on the elected primary coordinator. Reloadable.
    pub rebalancer_enabled: bool,
    /// Seconds between automatic rebalancer checks (minimum `1`, default `60`). Reloadable.
    #[serde(default = "default_shard_rebalance_interval_secs")]
    pub rebalance_interval_secs: u64,
    /// Relative skew threshold `((max - min) * 100 / avg)` that triggers a move. Reloadable.
    #[serde(default = "default_shard_rebalance_imbalance_percent")]
    pub rebalance_imbalance_percent: u8,
    /// Load metric: `"bytes"`, `"rows"`, or `"slots"`. Reloadable.
    #[serde(default = "default_shard_rebalance_metric")]
    pub rebalance_metric: String,
    /// Maximum contiguous slots moved in a single rebalancer step. Reloadable.
    #[serde(default = "default_shard_rebalance_max_batch_slots")]
    pub rebalance_max_batch_slots: u16,
    /// Peer primary endpoints known to the rebalancer coordinator.
    pub peers: Vec<ShardPeerConfig>,
}

impl Default for ShardConfig {
    fn default() -> Self {
        Self {
            cluster_id: None,
            shard_id: None,
            node_id: None,
            move_listen: None,
            move_token_file: None,
            move_tls_enabled: false,
            move_tls_cert_path: None,
            move_tls_key_path: None,
            move_tls_ca_path: None,
            allow_insecure_remote: false,
            max_concurrent_moves: default_shard_max_concurrent_moves(),
            drop_retention_secs: default_shard_drop_retention_secs(),
            move_batch_rows: default_shard_move_batch_rows(),
            move_copy_rate: 0,
            verify_write_groups: false,
            rebalancer_enabled: false,
            rebalance_interval_secs: default_shard_rebalance_interval_secs(),
            rebalance_imbalance_percent: default_shard_rebalance_imbalance_percent(),
            rebalance_metric: default_shard_rebalance_metric(),
            rebalance_max_batch_slots: default_shard_rebalance_max_batch_slots(),
            peers: Vec::new(),
        }
    }
}

impl ShardConfig {
    /// Validate `[shard]` configuration values at load/reload time.
    pub fn validate(&self) -> crate::Result<()> {
        if let Some(ref cid) = self.cluster_id {
            if uuid::Uuid::parse_str(cid.trim()).is_err() {
                return Err(crate::Error::config(format!(
                    "shard.cluster_id {:?} is not a valid UUID",
                    cid
                )));
            }
        }
        if let Some(ref nid) = self.node_id {
            if uuid::Uuid::parse_str(nid.trim()).is_err() {
                return Err(crate::Error::config(format!(
                    "shard.node_id {:?} is not a valid UUID",
                    nid
                )));
            }
        }
        if let Some(ref sid) = self.shard_id {
            if !sid.is_empty()
                && (sid.len() > 63
                    || !sid
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-')))
            {
                return Err(crate::Error::config(format!(
                    "shard.shard_id {:?} must be 1..=63 ASCII bytes of [A-Za-z0-9_.-]",
                    sid
                )));
            }
        }
        if let Some(ref addr) = self.move_listen {
            if addr.parse::<std::net::SocketAddr>().is_err() {
                return Err(crate::Error::config(format!(
                    "shard.move_listen {:?} is not a valid socket address (host:port)",
                    addr
                )));
            }
        }
        if self.max_concurrent_moves == 0 || self.max_concurrent_moves > 16 {
            return Err(crate::Error::config(format!(
                "shard.max_concurrent_moves must be in 1..=16, got {}",
                self.max_concurrent_moves
            )));
        }
        if self.move_batch_rows == 0 || self.move_batch_rows > 1_000_000 {
            return Err(crate::Error::config(format!(
                "shard.move_batch_rows must be in 1..=1000000, got {}",
                self.move_batch_rows
            )));
        }
        if self.rebalance_interval_secs == 0 {
            return Err(crate::Error::config("shard.rebalance_interval_secs must be at least 1"));
        }
        if self.rebalance_imbalance_percent == 0 || self.rebalance_imbalance_percent > 100 {
            return Err(crate::Error::config(format!(
                "shard.rebalance_imbalance_percent must be in 1..=100, got {}",
                self.rebalance_imbalance_percent
            )));
        }
        if !matches!(
            self.rebalance_metric.to_ascii_lowercase().as_str(),
            "bytes" | "rows" | "slots"
        ) {
            return Err(crate::Error::config(format!(
                "shard.rebalance_metric must be 'bytes', 'rows', or 'slots', got {:?}",
                self.rebalance_metric
            )));
        }
        if self.rebalance_max_batch_slots == 0 || self.rebalance_max_batch_slots > 16_384 {
            return Err(crate::Error::config(format!(
                "shard.rebalance_max_batch_slots must be in 1..=16384, got {}",
                self.rebalance_max_batch_slots
            )));
        }
        Ok(())
    }
}

/// `[repl]`: interactive shell defaults loaded alongside server/client config.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ReplSectionConfig {
    /// Enable Pipe SQL (`|>`, `FROM` comes first) by default in REPL sessions.
    pub pipe_syntax: bool,
    /// Initial `\x` expanded display mode (`off`, `on`, or `auto`).
    pub expanded: Option<String>,
}

/// `[observability]`: the monitoring key `GET /metrics` requires. Without a
/// key (and without `metrics_allow_loopback`) the endpoint answers 403.
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ObservabilityConfig {
    /// The monitoring key, sent as `Authorization: Bearer <key>` or
    /// `X-Monitoring-Key: <key>`. Prefer `metrics_token_file`.
    pub metrics_token: Option<String>,
    /// A file whose first line is the monitoring key.
    pub metrics_token_file: Option<PathBuf>,
    /// Serve `/metrics` without a key to a client on the loopback address.
    pub metrics_allow_loopback: bool,
}

impl std::fmt::Debug for ObservabilityConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObservabilityConfig")
            .field("metrics_token", &self.metrics_token.as_ref().map(|_| "<redacted>"))
            .field("metrics_token_file", &self.metrics_token_file)
            .field("metrics_allow_loopback", &self.metrics_allow_loopback)
            .finish()
    }
}

impl ObservabilityConfig {
    /// The monitoring key: `metrics_token`, else the first line of
    /// `metrics_token_file`. An empty key is no key.
    pub fn resolve_metrics_token(&self) -> std::io::Result<Option<String>> {
        let token = match (&self.metrics_token, &self.metrics_token_file) {
            (Some(token), _) => Some(token.trim().to_string()),
            (None, Some(path)) => std::fs::read_to_string(path)?
                .lines()
                .next()
                .map(|line| line.trim().to_string()),
            (None, None) => None,
        };
        Ok(token.filter(|t| !t.is_empty()))
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl Default for Config {
    fn default() -> Self {
        Self {
            profile: None,
            strict_config: false,
            storage: StorageConfig::default(),
            encryption: EncryptionConfig::default(),
            server: ServerConfig::default(),
            replication: ReplicationConfig::default(),
            performance: PerformanceConfig::default(),
            audit: crate::audit::AuditConfig::disabled(),
            optimizer: OptimizerConfig::default(),
            authentication: AuthenticationConfig::default(),
            compression: CompressionConfig::default(),
            materialized_views: MaterializedViewConfig::default(),
            vector: VectorConfig::default(),
            session: SessionConfig::default(),
            locks: LockConfig::default(),
            procedural: ProceduralConfig::default(),
            dump: DumpConfig::default(),
            resource_quotas: ResourceQuotaConfig::default(),
            api: ApiConfig::default(),
            observability: ObservabilityConfig::default(),
            mcp: McpConfig::default(),
            repl: ReplSectionConfig::default(),
            ai: crate::ai::AiConfig::default(),
            shard: ShardConfig::default(),
            security: SecurityConfig::default(),
            explicit_config_paths: Vec::new(),
        }
    }
}

/// What a config file's author most likely got wrong, found while loading it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigWarningKind {
    /// A top-level `[section]` nothing reads.
    UnknownSection,
    /// A key inside a known section that nothing reads.
    UnknownKey,
    /// A key that parses but that no code acts on (see [`INERT_KEYS`]).
    NoEffect,
}

/// One finding of [`Config::load_report`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfigWarning {
    pub kind: ConfigWarningKind,
    /// Dotted path of the key or section, e.g. `authentication.passwrod`.
    pub path: String,
    /// The full sentence logged for it.
    pub message: String,
}

/// Top-level sections of the configuration file.
const KNOWN_SECTIONS: &[&str] = &[
    "profile",
    "storage",
    "encryption",
    "server",
    "replication",
    "performance",
    "audit",
    "optimizer",
    "authentication",
    "compression",
    "materialized_views",
    "vector",
    "session",
    "locks",
    "procedural",
    "dump",
    "backup",
    "resource_quotas",
    "api",
    "observability",
    "mcp",
    "repl",
    "ai",
    "shard",
    "security",
];

/// Keys that the configuration file accepts and that no code acts on, with
/// the reason. A file that sets one gets a warning naming it; a file that
/// does not gets nothing. This table is the one place to shrink when a key
/// is wired.
pub const INERT_KEYS: &[(&str, &str)] = &[
    ("performance.simd_enabled", "nothing reads it"),
    ("performance.parallel_query", "nothing reads it"),
    ("optimizer.enabled", "the optimizer builds its own defaults and does not read this section"),
    ("optimizer.enable_seqscan", "the optimizer builds its own defaults and does not read this section"),
    ("optimizer.enable_indexscan", "the optimizer builds its own defaults and does not read this section"),
    ("optimizer.enable_hashjoin", "the optimizer builds its own defaults and does not read this section"),
    ("optimizer.enable_mergejoin", "the optimizer builds its own defaults and does not read this section"),
    ("optimizer.enable_nestloop", "the optimizer builds its own defaults and does not read this section"),
    ("optimizer.seq_page_cost", "the optimizer builds its own defaults and does not read this section"),
    ("optimizer.random_page_cost", "the optimizer builds its own defaults and does not read this section"),
    ("optimizer.cpu_tuple_cost", "the optimizer builds its own defaults and does not read this section"),
    ("optimizer.cpu_index_tuple_cost", "the optimizer builds its own defaults and does not read this section"),
    ("authentication.jwt_secret", "JWT authentication is not served by `start`"),
    ("authentication.jwt_expiration_secs", "JWT authentication is not served by `start`"),
    ("authentication.password_hash_algorithm", "nothing reads it"),
    ("authentication.users_file", "file-based authentication is not served by `start`"),
    (
        "storage.partition_policy",
        "declarative partitioning is built in from 5.0; this pre-5.0 switch has no effect",
    ),
    (
        "compression.default_type",
        "use [storage] compression instead; this legacy section is not wired to storage",
    ),
    (
        "compression.level",
        "use [storage] compression instead; this legacy section is not wired to storage",
    ),
    (
        "compression.enable_alp",
        "nothing reads it; [compression] is not wired to storage",
    ),
    (
        "compression.enable_fsst",
        "nothing reads it; [compression] is not wired to storage",
    ),
    (
        "compression.min_size_bytes",
        "nothing reads it; [compression] is not wired to storage",
    ),
    ("session.cleanup_interval_secs", "nothing reads it"),
    ("locks.deadlock_check_interval_ms", "nothing reads it"),
    ("locks.max_lock_holders", "nothing reads it"),
    ("resource_quotas.max_concurrent_queries", "nothing reads it"),
    (
        "resource_quotas.query_timeout_secs",
        "use [performance] query_timeout_secs or [storage] query_timeout_ms instead; nothing reads this key",
    ),
    (
        "audit.log_ddl",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
    (
        "audit.log_dml",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
    (
        "audit.log_select",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
    (
        "audit.log_transactions",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
    (
        "audit.log_auth",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
    (
        "audit.retention_days",
        "applies only to the library-only in-DB AuditLogger; use `[audit] max_segments` for the server file log",
    ),
    (
        "audit.async_buffer_size",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
    (
        "audit.enable_checksums",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log always SHA-256 chains",
    ),
    (
        "audit.max_query_length",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
    (
        "audit.capture_metadata.capture_client_ip",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
    (
        "audit.capture_metadata.capture_application_name",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
    (
        "audit.capture_metadata.capture_database_name",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
    (
        "audit.capture_metadata.capture_execution_time",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
    (
        "audit.capture_metadata.capture_custom_fields",
        "applies only to the library-only in-DB AuditLogger; the server `[audit]` file log ignores it",
    ),
];

/// The known key nearest to `key` (edit distance of at most 2), if any is
/// that close.
fn nearest_key<'a>(key: &str, known: impl Iterator<Item = &'a str>) -> Option<&'a str> {
    known
        .map(|candidate| (edit_distance(key, candidate), candidate))
        .filter(|(distance, _)| *distance <= 2)
        .min_by_key(|(distance, _)| *distance)
        .map(|(_, candidate)| candidate)
}

/// Levenshtein distance over chars; the inputs are short key names.
fn edit_distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut diagonal = row.first().copied().unwrap_or(0);
        if let Some(first) = row.first_mut() {
            *first = i + 1;
        }
        for (j, cb) in b.iter().enumerate() {
            let above = row.get(j + 1).copied().unwrap_or(0);
            let left = row.get(j).copied().unwrap_or(0);
            let cost = usize::from(ca != *cb);
            if let Some(cell) = row.get_mut(j + 1) {
                *cell = (above + 1).min(left + 1).min(diagonal + cost);
            }
            diagonal = above;
        }
    }
    row.last().copied().unwrap_or(0)
}

impl Config {
    /// Create in-memory configuration
    pub fn in_memory() -> Self {
        Self {
            storage: StorageConfig {
                path: None,
                memory_only: true,
                wal_enabled: false, // No WAL needed for in-memory mode
                ..Default::default()
            },
            audit: crate::audit::AuditConfig::disabled(),
            ..Default::default()
        }
    }

    /// Load configuration from file
    pub fn from_file(path: impl AsRef<std::path::Path>) -> crate::Result<Self> {
        let content = std::fs::read_to_string(path)?;
        Self::from_toml_str(&content)
    }

    /// Parse configuration from a TOML string, applying the `profile` bundle.
    ///
    /// Precedence (lowest to highest):
    /// 1. struct defaults,
    /// 2. the `profile` bundle (if the file sets `profile = "..."`),
    /// 3. explicit per-field values in the file.
    ///
    /// i.e. the profile only fills in bundled fields the file did not set
    /// explicitly — an explicit `[storage]` key in the file always wins.
    ///
    /// Unknown sections, unknown keys and keys that have no effect are logged
    /// once each as warnings; the load fails instead when the file says
    /// `strict_config = true`. See [`Config::load_report`] for the same
    /// findings as data.
    pub fn from_toml_str(content: &str) -> crate::Result<Self> {
        Self::from_toml_str_with(content, false)
    }

    /// [`Config::from_toml_str`] with strict mode forced on by the caller
    /// (`start --strict-config`): any warning becomes a load error.
    pub fn from_toml_str_with(content: &str, strict: bool) -> crate::Result<Self> {
        let (config, warnings) = Self::load_report(content)?;
        if (strict || config.strict_config) && !warnings.is_empty() {
            return Err(crate::Error::config(format!(
                "strict config: the file has {} problem(s) and strict mode refuses it:\n{}",
                warnings.len(),
                warnings
                    .iter()
                    .map(|w| format!("  - {}", w.message))
                    .collect::<Vec<_>>()
                    .join("\n")
            )));
        }
        for warning in &warnings {
            tracing::warn!("{}", warning.message);
        }
        Ok(config)
    }

    /// [`Config::from_file`] with strict mode forced on by the caller.
    pub fn from_file_with(path: impl AsRef<std::path::Path>, strict: bool) -> crate::Result<Self> {
        let content = std::fs::read_to_string(path)?;
        Self::from_toml_str_with(&content, strict)
    }

    /// Parse a TOML string and report what the loader found wrong with it,
    /// as data: nothing is logged here.
    ///
    /// A hard problem (bad syntax, a wrong type, a key in a
    /// `deny_unknown_fields` section) is an `Err`. Everything softer is a
    /// [`ConfigWarning`]: a section or key nothing reads (probably a typo),
    /// and a key that parses but that no code acts on ([`INERT_KEYS`]).
    pub fn load_report(content: &str) -> crate::Result<(Self, Vec<ConfigWarning>)> {
        let mut ignored: Vec<String> = Vec::new();
        let mut config: Config = serde_ignored::deserialize(toml::Deserializer::new(content), |path| {
            ignored.push(path.to_string());
        })
        .map_err(|e| crate::Error::config(format!("Failed to parse config: {}", e)))?;

        // Re-parse as a raw TOML document. Consumers: the profile-precedence
        // check below, and the warnings.
        let raw: toml::Value =
            toml::from_str(content).map_err(|e| crate::Error::config(format!("Failed to parse config: {}", e)))?;

        let mut warnings = Self::unknown_key_warnings(&ignored);
        warnings.extend(Self::inert_key_warnings(&raw));

        // `#[serde(skip)]` gives this `false` after deserialization regardless, so
        // derive it from the raw document: only it can say whether the operator
        // actually wrote `[api] jwt_secret`. A generated secret is otherwise
        // indistinguishable from a configured one.
        config.api.jwt_secret_is_ephemeral = raw.get("api").and_then(|api| api.get("jwt_secret")).is_none();
        config.storage.explicit_storage_keys = raw
            .get("storage")
            .and_then(|s| s.as_table())
            .map(|t| t.keys().cloned().collect())
            .unwrap_or_default();
        config.explicit_config_paths.clear();
        for section in ["storage", "performance", "server", "vector"] {
            if let Some(table) = raw.get(section).and_then(|s| s.as_table()) {
                for key in table.keys() {
                    config.explicit_config_paths.push(format!("{section}.{key}"));
                }
            }
        }
        config.storage.durable_commit_explicit = config
            .storage
            .explicit_storage_keys
            .iter()
            .any(|k| k == "durable_commit");
        config.performance.result_cache_explicit = raw
            .get("performance")
            .and_then(|p| p.get("result_cache_max_bytes"))
            .is_some();

        if let Some(profile) = config.profile {
            // Which section keys the file set EXPLICITLY — after serde
            // deserialization a default is indistinguishable from an explicit value.
            config.apply_profile_defaults_for_sections(profile, |section, key| {
                raw.get(section).and_then(|s| s.get(key)).is_some()
            });
        }
        // Sprinter 746342a0bfbb: refused at load, not at the first CREATE INDEX.
        config.vector.validate()?;
        // Spec R5.1: and not at the first contended write, which 0 would fail at once.
        config.session.validate_lock_timeout()?;
        // Spec R5.2: and this one at load, not at the first volatile ADD COLUMN.
        config.storage.validate()?;
        config.shard.validate()?;
        Ok((config, warnings))
    }

    /// Unknown paths the deserializer skipped, as warnings. A one-segment path
    /// is a section; a longer one is a key inside a known section, with the
    /// nearest known sibling suggested when one is close.
    fn unknown_key_warnings(ignored: &[String]) -> Vec<ConfigWarning> {
        let defaults = toml::Value::try_from(Config::default()).ok();
        let mut warnings = Vec::new();
        for path in ignored {
            let segments: Vec<&str> = path.split('.').collect();
            if let [section] = segments.as_slice() {
                warnings.push(Self::unknown_section_warning(section));
                continue;
            }
            let Some((key, parents)) = segments.split_last() else {
                continue;
            };
            // Siblings the default configuration serializes at the same level.
            let mut level = defaults.as_ref();
            for parent in parents {
                level = level.and_then(|value| value.get(*parent));
            }
            let suggestion = level
                .and_then(toml::Value::as_table)
                .and_then(|table| nearest_key(key, table.keys().map(String::as_str)));
            let hint = match suggestion {
                Some(near) => format!(" — did you mean `{near}`?"),
                None => String::new(),
            };
            warnings.push(ConfigWarning {
                kind: ConfigWarningKind::UnknownKey,
                path: path.clone(),
                message: format!("config: unknown key `{path}` is IGNORED{hint} It has no effect."),
            });
        }
        warnings
    }

    fn unknown_section_warning(key: &str) -> ConfigWarning {
        // Cheap nearest-match: prefix relation in either direction covers the
        // realistic confusions (auth/authentication, vec/vector, perf/performance).
        let suggestion = KNOWN_SECTIONS
            .iter()
            .find(|k| k.starts_with(key) || key.starts_with(*k));
        let message = match suggestion {
            Some(k) => format!(
                "config: unknown section [{key}] is IGNORED — did you mean [{k}]? \
                 Settings under [{key}] have no effect."
            ),
            None => format!("config: unknown section [{key}] is IGNORED — settings under it have no effect."),
        };
        ConfigWarning {
            kind: ConfigWarningKind::UnknownSection,
            path: key.to_string(),
            message,
        }
    }

    /// Keys the file sets that [`INERT_KEYS`] says no code acts on.
    fn inert_key_warnings(raw: &toml::Value) -> Vec<ConfigWarning> {
        INERT_KEYS
            .iter()
            .filter(|(path, _)| {
                let mut value = Some(raw);
                for segment in path.split('.') {
                    value = value.and_then(|v| v.get(segment));
                }
                value.is_some()
            })
            .map(|(path, reason)| ConfigWarning {
                kind: ConfigWarningKind::NoEffect,
                path: (*path).to_string(),
                message: format!("config: `{path}` has no effect: {reason}"),
            })
            .collect()
    }

    /// Default configuration with a named profile bundle applied.
    pub fn with_profile(profile: ProfileConfig) -> Self {
        let mut config = Config {
            profile: Some(profile),
            ..Config::default()
        };
        config.apply_profile_defaults_for_sections(profile, |_, _| false);
        config
    }

    /// True if `section.key` was explicitly written in the parsed TOML config.
    pub fn was_explicitly_set(&self, section: &str, key: &str) -> bool {
        if section == "storage" && self.storage.explicit_storage_keys.iter().any(|k| k == key) {
            return true;
        }
        self.explicit_config_paths
            .iter()
            .any(|path| path.split_once('.') == Some((section, key)))
    }

    /// Apply a profile's bundled storage settings, skipping any `[storage]` field
    /// for which `explicitly_set(key)` returns true (explicit fields win).
    pub fn apply_profile_defaults(&mut self, profile: ProfileConfig, explicitly_set: impl Fn(&str) -> bool) {
        self.apply_profile_defaults_for_sections(profile, |section, key| section == "storage" && explicitly_set(key));
    }

    /// Apply a profile's bundled settings across `[storage]`, `[performance]`,
    /// `[server]`, and `[vector]`, skipping any field for which
    /// `explicitly_set(section, key)` returns true.
    pub fn apply_profile_defaults_for_sections(
        &mut self,
        profile: ProfileConfig,
        explicitly_set: impl Fn(&str, &str) -> bool,
    ) {
        let bundle = profile.bundle();
        if !explicitly_set("storage", "wal_sync_mode") {
            self.storage.wal_sync_mode = bundle.wal_sync_mode;
        }
        if !explicitly_set("storage", "time_travel_enabled") {
            self.storage.time_travel_enabled = bundle.time_travel_enabled;
        }
        if let Some(durable_commit) = bundle.durable_commit {
            if !explicitly_set("storage", "durable_commit") {
                self.storage.durable_commit = durable_commit;
                self.storage.durable_commit_explicit = true;
            }
        }
        if let Some(compression) = bundle.compression {
            if !explicitly_set("storage", "compression") {
                self.storage.compression = compression;
            }
        }
        if let Some(cache_size) = bundle.cache_size {
            if !explicitly_set("storage", "cache_size") {
                self.storage.cache_size = cache_size;
            }
        }
        if let Some(version_retention) = bundle.version_retention {
            if !explicitly_set("storage", "version_retention") {
                self.storage.version_retention = Some(version_retention.to_string());
            }
        }
        if let Some(wb) = bundle.rocksdb_write_buffer_size {
            if !explicitly_set("storage", "rocksdb_write_buffer_size") {
                self.storage.rocksdb_write_buffer_size = Some(wb);
            }
        }
        if let Some(n) = bundle.rocksdb_max_write_buffer_number {
            if !explicitly_set("storage", "rocksdb_max_write_buffer_number") {
                self.storage.rocksdb_max_write_buffer_number = Some(n);
            }
        }
        if let Some(n) = bundle.rocksdb_level0_file_num_compaction_trigger {
            if !explicitly_set("storage", "rocksdb_level0_file_num_compaction_trigger") {
                self.storage.rocksdb_level0_file_num_compaction_trigger = Some(n);
            }
        }
        if let Some(n) = bundle.rocksdb_max_background_jobs {
            if !explicitly_set("storage", "rocksdb_max_background_jobs") {
                self.storage.rocksdb_max_background_jobs = Some(n);
            }
        }
        if let Some(n) = bundle.rocksdb_max_subcompactions {
            if !explicitly_set("storage", "rocksdb_max_subcompactions") {
                self.storage.rocksdb_max_subcompactions = Some(n);
            }
        }
        if let Some(max_bytes) = bundle.result_cache_max_bytes {
            if !explicitly_set("performance", "result_cache_max_bytes") {
                self.performance.result_cache_max_bytes = max_bytes;
                self.performance.result_cache_explicit = true;
            }
        }
        if let Some(entry_bytes) = bundle.result_cache_max_entry_bytes {
            if !explicitly_set("performance", "result_cache_max_entry_bytes") {
                self.performance.result_cache_max_entry_bytes = entry_bytes;
            }
        }
        if let Some(join_mb) = bundle.join_memory_limit_mb {
            if !explicitly_set("performance", "join_memory_limit_mb") {
                self.performance.join_memory_limit_mb = join_mb;
            }
        }
        if let Some(max_conns) = bundle.max_connections {
            if !explicitly_set("server", "max_connections") {
                self.server.max_connections = max_conns;
            }
        }
        if let Some(m) = bundle.hnsw_m {
            if !explicitly_set("vector", "hnsw_m") {
                self.vector.hnsw_m = m;
            }
        }
        if let Some(ef) = bundle.hnsw_ef_construction {
            if !explicitly_set("vector", "hnsw_ef_construction") {
                self.vector.hnsw_ef_construction = ef;
            }
        }
        if let Some(enable_pq) = bundle.enable_pq {
            if !explicitly_set("vector", "enable_pq") {
                self.vector.enable_pq = enable_pq;
            }
        }
    }

    /// Save configuration to file
    pub fn save_to_file(&self, path: impl AsRef<std::path::Path>) -> crate::Result<()> {
        let content = toml::to_string_pretty(self)
            .map_err(|e| crate::Error::config(format!("Failed to serialize config: {}", e)))?;
        std::fs::write(path, content)?;
        Ok(())
    }

    /// Validate all configuration sections
    pub fn validate(&self) -> crate::Result<()> {
        self.server.validate_connection_policy()?;
        self.storage.validate()?;
        self.replication.validate()?;
        self.session.validate()?;
        self.locks.validate()?;
        self.dump.validate()?;
        self.resource_quotas.validate()?;
        self.vector.validate()?;
        self.mcp.validate()?;
        self.ai.validate()?;
        self.shard.validate()?;
        Ok(())
    }
}

/// Replication configuration for the `start` command (spec P2.1: one
/// replication connection per standby, physical only).
///
/// Explicit CLI arguments override individual fields from this section. Endpoint
/// validation checks syntax without DNS/network access; connection attempts resolve
/// hostnames later. Role-dependent requirements are checked after CLI overrides.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReplicationConfig {
    /// standalone, primary, or standby (case-insensitive).
    pub role: String,
    /// THE replication port (protocol `NPHYS004`): a primary serves its
    /// standbys here — snapshot copies, physical WAL, heartbeats and
    /// acknowledgements on one connection each. It binds on `--listen`'s
    /// address only when that is loopback, or with `tls_enabled` /
    /// `allow_insecure_remote` (spec P2.2); otherwise on `127.0.0.1`.
    /// Separate from PostgreSQL and HTTP.
    #[serde(alias = "port")]
    pub replication_port: u16,
    /// How long a standby's listeners wait for it to stream before they open
    /// anyway (not ready), including DNS, in seconds (1..=3600).
    pub startup_timeout_secs: u64,
    /// The primary's replication port (`host:port`), required for a standby.
    pub primary_host: Option<String>,
    /// Standby endpoints (informational).
    pub standby_hosts: Vec<String>,
    /// async, semi-sync (alias semisync), or sync (case-insensitive). On a
    /// primary: what a commit waits for — `semi-sync`, `min_acks` standbys
    /// hold it durably; `sync`, `min_acks` standbys have applied it.
    pub sync_mode: String,
    /// How many standbys must acknowledge a commit in sync/semi-sync mode
    /// (1..=64). Default 1.
    pub min_acks: usize,
    /// How long a sync/semi-sync commit waits for its acknowledgements, in
    /// milliseconds (1..=86400000). Default 10000.
    pub sync_timeout_ms: u64,
    /// What a commit does when its acknowledgements do not arrive in time:
    /// `"warn"` (default) commits with a WARN and the primary commits
    /// asynchronously until `min_acks` standbys acknowledge again; `"fail"`
    /// reports the commit to its PostgreSQL-wire client as an error — the
    /// commit is already durable on the primary, like PostgreSQL's cancelled
    /// synchronous commit, so a blind retry writes it twice.
    pub sync_timeout_action: String,
    /// The replication port's source settings and bounded RocksDB WAL retention.
    pub physical: PhysicalReplicationConfig,
    /// Spec P3.1: `[replication.archive]` — the archived WAL segments every
    /// HA node (a primary with a replication token, and a standby) seals
    /// beside its data directory, and the recovery window they are kept for.
    pub archive: ArchiveConfig,
    /// Stable node UUID; generated at startup if absent.
    pub node_id: Option<String>,
    /// Path to the owner-only 32-byte token file that authenticates the
    /// replication connection. A primary REQUIRES every standby to present the
    /// same token before it is registered or receives anything, and a standby
    /// presents it to the primary. The token bytes are NEVER read from TOML or
    /// the environment.
    ///
    /// SECURITY CONTRACT: the token is the replication connection's
    /// authentication, in every transport mode. Over TLS (`tls_enabled` on
    /// the primary, `primary_tls` on the standby; spec P2.2) it travels
    /// encrypted and the standby has verified the primary's certificate; with
    /// mutual TLS (`tls_ca_path`) the primary has verified the standby's too,
    /// and the token is still checked. Over plaintext it is a raw bearer, safe
    /// only on loopback or with the explicit `allow_insecure_remote` opt-in.
    #[serde(default)]
    pub token_file: Option<std::path::PathBuf>,
    /// Acknowledgment that the replication connection may cross a
    /// non-loopback network in PLAINTEXT, token included (spec P2.2). Without
    /// it a primary binds its replication port on loopback unless
    /// `tls_enabled`, and a standby refuses a non-loopback `primary_host`
    /// unless `primary_tls`. Isolated development only; an INSECURE warning is
    /// printed once. Also the precondition of
    /// `primary_tls_insecure_skip_verify`. Set via
    /// `--allow-insecure-replication-remote`.
    #[serde(default)]
    pub allow_insecure_remote: bool,
    /// PRIMARY (spec P2.2): serve the replication port over TLS, which lets it
    /// bind on a non-loopback `--listen` address. The certificate and key are
    /// `tls_cert_path` / `tls_key_path`, else the `[server]` pair (`--tls-cert`
    /// / `--tls-key`, or `[server] tls_cert_path` / `tls_key_path` with
    /// `[server] tls_enabled`); with neither the primary refuses to start.
    /// `--replication-tls`.
    #[serde(default)]
    pub tls_enabled: bool,
    /// PRIMARY: PEM certificate chain of the replication port.
    /// `--replication-tls-cert`.
    pub tls_cert_path: Option<std::path::PathBuf>,
    /// PRIMARY: PEM private key of the replication port.
    /// `--replication-tls-key`.
    pub tls_key_path: Option<std::path::PathBuf>,
    /// PRIMARY: PEM CA certificate(s). When set, every standby must present a
    /// client certificate issued by it (mutual TLS); the token is still
    /// checked. `--replication-tls-ca`.
    pub tls_ca_path: Option<std::path::PathBuf>,
    /// PRIMARY: offer the `X25519MLKEM768` hybrid post-quantum key exchange on
    /// the replication port. Unset: follows `--tls-post-quantum` (`[server]
    /// tls_post_quantum`). `--replication-tls-post-quantum[=true|false]`.
    pub tls_post_quantum: Option<bool>,
    /// STANDBY: connect to the primary over TLS. Unset: on when `primary_host`
    /// resolves to a non-loopback address, off on loopback.
    /// `--primary-tls[=true|false]`.
    pub primary_tls: Option<bool>,
    /// STANDBY: PEM CA certificate(s) the primary's certificate must chain to;
    /// unset, the system trust store. `--primary-ca`.
    pub primary_tls_ca_path: Option<std::path::PathBuf>,
    /// STANDBY: the name the primary's certificate must carry; unset, the host
    /// part of `primary_host`. An IP literal is verified as an IP subject
    /// alternative name. `--primary-server-name`.
    pub primary_tls_server_name: Option<String>,
    /// STANDBY: PEM client certificate presented to a mutual-TLS primary.
    /// `--primary-client-cert`; requires `primary_tls_client_key_path`.
    pub primary_tls_client_cert_path: Option<std::path::PathBuf>,
    /// STANDBY: PEM private key of `primary_tls_client_cert_path`.
    /// `--primary-client-key`.
    pub primary_tls_client_key_path: Option<std::path::PathBuf>,
    /// STANDBY: accept ANY primary certificate (no chain or name check). Only
    /// honoured together with `allow_insecure_remote` (refused otherwise);
    /// warned at start. `--primary-tls-insecure-skip-verify`.
    #[serde(default)]
    pub primary_tls_insecure_skip_verify: bool,
    /// PRIMARY (spec P2.2): how long a bootstrap copy's checkpoint export is
    /// kept after the session that opened it ends, so a standby whose
    /// download was interrupted reconnects to the SAME snapshot and resumes it
    /// instead of starting over. A leased checkpoint is hard links to the
    /// primary's SST files: it pins their disk space while it is kept.
    /// Seconds, 0..=604800 (0: dropped with its session). Default 3600.
    /// `--snapshot-export-lease-secs`.
    pub snapshot_export_lease_secs: u64,
    /// PRIMARY: at most this many leased exports are kept; past it the oldest
    /// is dropped. 1..=64, default 4. `--snapshot-export-max-leases`.
    pub snapshot_export_max_leases: usize,
    /// How many logical-WAL entries a PRIMARY keeps below its checkpoint: its
    /// own redo window. No standby reads the logical WAL (a standby follows
    /// the physical WAL), so this is not standby history. Ignored unless
    /// `role = "primary"`. Default 0: every entry is deleted at each checkpoint.
    pub logical_wal_retention_entries: u64,
    /// How long a physical standby that has lost its primary keeps reporting
    /// itself READY (spec P1.3): `/ready`, `heliosdb_require_ready()` and the
    /// read guard treat a `reconnecting` standby as ready while it has been
    /// disconnected for at most this long, so a brief primary restart does not
    /// take every replica out of a proxy's read set at once. Past it the
    /// standby keeps running and keeps its data, but refuses data reads with
    /// SQLSTATE 55000 until it has caught up again. Seconds or a single
    /// `s`/`m`/`h`/`d`/`w` suffix; `"0"` means "not ready the moment the
    /// primary is lost". Default `"30s"`. Ignored unless `role = "standby"`.
    pub max_standby_lag: String,
    /// What a physical standby does when its receiver reaches a state it
    /// cannot recover from by itself — a history mismatch, a gap in the
    /// primary's WAL, a poisoned store, a data directory it may not adopt
    /// (spec P1.3, field finding J2). `"stay-up"` (default): the process and
    /// its listeners stay up in posture `needs_recovery`, refusing data reads
    /// with SQLSTATE 55000 and reporting the reason on `/health`, so an
    /// operator (or a proxy) sees why instead of a crash loop. `"exit"`: the
    /// process exits with the reason, for supervisors that rebuild a standby
    /// on exit. Ignored unless `role = "standby"`.
    pub on_unrecoverable: String,
    /// Spec P3.2 §3: where a STANDBY gets its write groups. `"primary"`
    /// (default): from its primary's replication port (`primary_host`).
    /// `"archive"`: from archived WAL segments that appear in
    /// `archive_source` — managed recovery from archived logs, with no
    /// replication connection at all; the standby serves reads meanwhile and
    /// is ready while the segment holding its cursor is at most
    /// `max_standby_lag` old. `--source`.
    pub source: String,
    /// Spec P3.2 §3: the directories an archive-only standby
    /// (`source = "archive"`) applies segments from, as they appear
    /// (operator copies, NFS, rsync). `--archive-source DIR`, repeatable.
    pub archive_source: Vec<std::path::PathBuf>,
    /// Spec P5.2 §4, §8.B: what a STANDBY's online promotion (`SELECT
    /// pg_promote(…)`) does when its primary cannot be REACHED — the receiver
    /// has no live session to it for `promote_fence_timeout` (it is down, the
    /// receiver is reconnecting) — before it answered the fence. `"allow"`
    /// (default): promote anyway, with what this standby holds — Oracle's
    /// `FAILOVER`, what HeliosDB Proxy's failover needs, as it promotes
    /// precisely when the primary is dead; writes the old primary committed
    /// after that are lost, and it is NOT fenced if it still runs (STONITH is
    /// the operator's: stop it, or the first receiver of the new epoch that
    /// reaches it fences it). `"refuse"`: the promotion aborts (55000) and the
    /// standby keeps following — a cluster that promotes by `SWITCHOVER` only
    /// (graceful, primary reachable); an unreachable primary is then promoted
    /// past offline with `heliosdb-nano promote --force`. Never applied to a
    /// primary that answers, however slowly (the promotion waits for its
    /// fence), nor after it answered `Fenced`. A primary that REFUSES the
    /// fence always aborts the promotion.
    pub promote_without_fence: String,
    /// Spec P5.2 §4, §8.B: how long an online promotion's primary must stay
    /// unreachable before `promote_without_fence` applies, and before a
    /// fenced primary lost during the catch-up aborts the promotion. Seconds
    /// or one `s`/`m`/`h` suffix, 1 s to 1 h. Default `"10s"`.
    pub promote_fence_timeout: String,
}

impl std::fmt::Debug for ReplicationConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Only the token file PATH is present here; the secret itself never
        // reaches this struct (it is read from the file on demand).
        f.debug_struct("ReplicationConfig")
            .field("role", &self.role)
            .field("replication_port", &self.replication_port)
            .field("startup_timeout_secs", &self.startup_timeout_secs)
            .field("primary_host", &self.primary_host)
            .field("standby_hosts", &self.standby_hosts)
            .field("sync_mode", &self.sync_mode)
            .field("min_acks", &self.min_acks)
            .field("sync_timeout_ms", &self.sync_timeout_ms)
            .field("sync_timeout_action", &self.sync_timeout_action)
            .field("physical", &self.physical)
            .field("archive", &self.archive)
            .field("node_id", &self.node_id)
            .field("token_file", &self.token_file)
            .field("allow_insecure_remote", &self.allow_insecure_remote)
            .field("tls_enabled", &self.tls_enabled)
            .field("tls_cert_path", &self.tls_cert_path)
            .field("tls_key_path", &self.tls_key_path)
            .field("tls_ca_path", &self.tls_ca_path)
            .field("tls_post_quantum", &self.tls_post_quantum)
            .field("primary_tls", &self.primary_tls)
            .field("primary_tls_ca_path", &self.primary_tls_ca_path)
            .field("primary_tls_server_name", &self.primary_tls_server_name)
            .field("primary_tls_client_cert_path", &self.primary_tls_client_cert_path)
            .field("primary_tls_client_key_path", &self.primary_tls_client_key_path)
            .field(
                "primary_tls_insecure_skip_verify",
                &self.primary_tls_insecure_skip_verify,
            )
            .field("snapshot_export_lease_secs", &self.snapshot_export_lease_secs)
            .field("snapshot_export_max_leases", &self.snapshot_export_max_leases)
            .field("logical_wal_retention_entries", &self.logical_wal_retention_entries)
            .field("max_standby_lag", &self.max_standby_lag)
            .field("on_unrecoverable", &self.on_unrecoverable)
            .field("source", &self.source)
            .field("archive_source", &self.archive_source)
            .field("promote_without_fence", &self.promote_without_fence)
            .field("promote_fence_timeout", &self.promote_fence_timeout)
            .finish()
    }
}

impl Default for ReplicationConfig {
    fn default() -> Self {
        Self {
            role: "standalone".to_string(),
            physical: PhysicalReplicationConfig::default(),
            archive: ArchiveConfig::default(),
            replication_port: 5433,
            startup_timeout_secs: 30,
            primary_host: None,
            standby_hosts: Vec::new(),
            sync_mode: "async".to_string(),
            min_acks: Self::DEFAULT_MIN_ACKS,
            sync_timeout_ms: Self::DEFAULT_SYNC_TIMEOUT_MS,
            sync_timeout_action: Self::SYNC_TIMEOUT_WARN.to_string(),
            node_id: None,
            token_file: None,
            allow_insecure_remote: false,
            tls_enabled: false,
            tls_cert_path: None,
            tls_key_path: None,
            tls_ca_path: None,
            tls_post_quantum: None,
            primary_tls: None,
            primary_tls_ca_path: None,
            primary_tls_server_name: None,
            primary_tls_client_cert_path: None,
            primary_tls_client_key_path: None,
            primary_tls_insecure_skip_verify: false,
            snapshot_export_lease_secs: Self::DEFAULT_SNAPSHOT_EXPORT_LEASE_SECS,
            snapshot_export_max_leases: Self::DEFAULT_SNAPSHOT_EXPORT_MAX_LEASES,
            logical_wal_retention_entries: Self::DEFAULT_LOGICAL_WAL_RETENTION_ENTRIES,
            max_standby_lag: Self::DEFAULT_MAX_STANDBY_LAG.to_string(),
            on_unrecoverable: Self::ON_UNRECOVERABLE_STAY_UP.to_string(),
            source: Self::SOURCE_PRIMARY.to_string(),
            archive_source: Vec::new(),
            promote_without_fence: Self::PROMOTE_WITHOUT_FENCE_ALLOW.to_string(),
            promote_fence_timeout: Self::DEFAULT_PROMOTE_FENCE_TIMEOUT.to_string(),
        }
    }
}

impl ReplicationConfig {
    /// Default redo window a primary keeps below its logical-WAL checkpoint
    /// (spec P2.1: no standby reads it, so none).
    pub const DEFAULT_LOGICAL_WAL_RETENTION_ENTRIES: u64 = 0;
    /// Default `min_acks`.
    pub const DEFAULT_MIN_ACKS: usize = 1;
    /// Upper bound accepted for `min_acks` (the most sessions a source serves).
    pub const MAX_MIN_ACKS: usize = 64;
    /// Default `sync_timeout_ms`.
    pub const DEFAULT_SYNC_TIMEOUT_MS: u64 = 10_000;
    /// Upper bound accepted for `sync_timeout_ms`: one day.
    pub const MAX_SYNC_TIMEOUT_MS: u64 = 86_400_000;
    /// `sync_timeout_action` values.
    pub const SYNC_TIMEOUT_WARN: &str = "warn";
    pub const SYNC_TIMEOUT_FAIL: &str = "fail";
    /// Upper bound accepted for `logical_wal_retention_entries`.
    pub const MAX_LOGICAL_WAL_RETENTION_ENTRIES: u64 = 100_000_000;
    /// Default `max_standby_lag`.
    pub const DEFAULT_MAX_STANDBY_LAG: &str = "30s";
    /// Upper bound accepted for `max_standby_lag`: a standby that claims to be
    /// ready after a day without its primary is not a read replica any more.
    pub const MAX_STANDBY_LAG_SECS: u64 = 86_400;
    /// `on_unrecoverable` values.
    pub const ON_UNRECOVERABLE_STAY_UP: &str = "stay-up";
    pub const ON_UNRECOVERABLE_EXIT: &str = "exit";
    /// Default `snapshot_export_lease_secs`: one hour.
    pub const DEFAULT_SNAPSHOT_EXPORT_LEASE_SECS: u64 = 3600;
    /// Upper bound accepted for `snapshot_export_lease_secs`: a week.
    pub const MAX_SNAPSHOT_EXPORT_LEASE_SECS: u64 = 604_800;
    /// Default `snapshot_export_max_leases`.
    pub const DEFAULT_SNAPSHOT_EXPORT_MAX_LEASES: usize = 4;
    /// Upper bound accepted for `snapshot_export_max_leases`.
    pub const MAX_SNAPSHOT_EXPORT_MAX_LEASES: usize = 64;
    /// `source` values (spec P3.2 §3).
    pub const SOURCE_PRIMARY: &str = "primary";
    pub const SOURCE_ARCHIVE: &str = "archive";
    /// Most `archive_source` directories.
    pub const MAX_ARCHIVE_SOURCES: usize = 16;
    /// `promote_without_fence` values (spec P5.2 §4).
    pub const PROMOTE_WITHOUT_FENCE_ALLOW: &str = "allow";
    pub const PROMOTE_WITHOUT_FENCE_REFUSE: &str = "refuse";
    /// Default `promote_fence_timeout`.
    pub const DEFAULT_PROMOTE_FENCE_TIMEOUT: &str = "10s";
    /// Upper bound accepted for `promote_fence_timeout`.
    pub const MAX_PROMOTE_FENCE_TIMEOUT_SECS: u64 = 3600;

    /// Whether an online promotion continues when the primary does not
    /// answer its fence (`promote_without_fence = "allow"`, validated by
    /// [`Self::validate`]).
    pub fn promote_allows_unfenced(&self) -> bool {
        !self
            .promote_without_fence
            .trim()
            .eq_ignore_ascii_case(Self::PROMOTE_WITHOUT_FENCE_REFUSE)
    }

    /// `promote_fence_timeout` as a duration (1 s to 1 h).
    pub fn promote_fence_timeout_duration(&self) -> crate::Result<std::time::Duration> {
        let secs = parse_retention_duration_secs(&self.promote_fence_timeout).map_err(|_| {
            crate::Error::config(format!(
                "invalid replication.promote_fence_timeout '{}': expected seconds or <n>[s|m|h], e.g. \"10s\"",
                self.promote_fence_timeout
            ))
        })?;
        if !(1..=Self::MAX_PROMOTE_FENCE_TIMEOUT_SECS).contains(&secs) {
            return Err(crate::Error::config(format!(
                "replication.promote_fence_timeout must be between 1s and {}s",
                Self::MAX_PROMOTE_FENCE_TIMEOUT_SECS
            )));
        }
        Ok(std::time::Duration::from_secs(secs))
    }

    /// Whether a standby follows archived segments rather than a primary
    /// (`source = "archive"`, validated by [`Self::validate`]).
    pub fn follows_archive(&self) -> bool {
        self.source.trim().eq_ignore_ascii_case(Self::SOURCE_ARCHIVE)
    }

    /// Whether a standby connects to its primary over TLS: `primary_tls` when
    /// set, else on exactly when the primary's address is not loopback.
    pub fn primary_tls_for(&self, non_loopback: bool) -> bool {
        self.primary_tls.unwrap_or(non_loopback)
    }

    /// The TLS settings checked without touching any file (spec P2.2); the
    /// certificate files themselves are loaded, and refused, at start.
    fn validate_tls(&self) -> crate::Result<()> {
        for (cert, key, cert_key, key_key) in [
            (&self.tls_cert_path, &self.tls_key_path, "tls_cert_path", "tls_key_path"),
            (
                &self.primary_tls_client_cert_path,
                &self.primary_tls_client_key_path,
                "primary_tls_client_cert_path",
                "primary_tls_client_key_path",
            ),
        ] {
            if cert.is_some() != key.is_some() {
                return Err(crate::Error::config(format!(
                    "replication.{cert_key} and replication.{key_key} must be set together"
                )));
            }
        }
        if let Some(name) = &self.primary_tls_server_name {
            let name = name.trim();
            if name.is_empty() || rustls::pki_types::ServerName::try_from(name.to_string()).is_err() {
                return Err(crate::Error::config(format!(
                    "replication.primary_tls_server_name '{name}' is neither a DNS name nor an IP address"
                )));
            }
        }
        if self.primary_tls_insecure_skip_verify && !self.allow_insecure_remote {
            return Err(crate::Error::config(
                "replication.primary_tls_insecure_skip_verify (--primary-tls-insecure-skip-verify) accepts any \
                 certificate, so it is only honoured together with allow_insecure_remote \
                 (--allow-insecure-replication-remote)",
            ));
        }
        if self.snapshot_export_lease_secs > Self::MAX_SNAPSHOT_EXPORT_LEASE_SECS {
            return Err(crate::Error::config(format!(
                "replication.snapshot_export_lease_secs must be at most {}",
                Self::MAX_SNAPSHOT_EXPORT_LEASE_SECS
            )));
        }
        if !(1..=Self::MAX_SNAPSHOT_EXPORT_MAX_LEASES).contains(&self.snapshot_export_max_leases) {
            return Err(crate::Error::config(format!(
                "replication.snapshot_export_max_leases must be between 1 and {}",
                Self::MAX_SNAPSHOT_EXPORT_MAX_LEASES
            )));
        }
        Ok(())
    }

    /// `max_standby_lag` as a duration (validated by [`Self::validate`]).
    pub fn max_standby_lag_duration(&self) -> crate::Result<std::time::Duration> {
        let secs = parse_retention_duration_secs(&self.max_standby_lag).map_err(|_| {
            crate::Error::config(format!(
                "invalid replication.max_standby_lag '{}': expected seconds or <n>[s|m|h|d|w], e.g. \"30s\"",
                self.max_standby_lag
            ))
        })?;
        if secs > Self::MAX_STANDBY_LAG_SECS {
            return Err(crate::Error::config(format!(
                "replication.max_standby_lag must be at most {}s",
                Self::MAX_STANDBY_LAG_SECS
            )));
        }
        Ok(std::time::Duration::from_secs(secs))
    }

    /// Whether `on_unrecoverable = "exit"` (validated by [`Self::validate`]).
    pub fn exit_on_unrecoverable(&self) -> bool {
        self.on_unrecoverable
            .trim()
            .eq_ignore_ascii_case(Self::ON_UNRECOVERABLE_EXIT)
    }

    /// The redo window the storage engine should apply: the configured value
    /// on a primary, 0 everywhere else.
    pub fn effective_logical_wal_retention(&self) -> u64 {
        if self.role.eq_ignore_ascii_case("primary") {
            self.logical_wal_retention_entries
        } else {
            0
        }
    }

    /// Validate configured values without requiring role-dependent CLI arguments.
    pub fn validate(&self) -> crate::Result<()> {
        match self.role.to_ascii_lowercase().as_str() {
            "standalone" | "primary" | "standby" => {}
            "observer" => {
                return Err(crate::Error::config(
                    "replication.role 'observer' was removed with the native v3 replication channel; fencing \
                     returns with promotion support. Use standalone, primary, or standby",
                ))
            }
            _ => {
                return Err(crate::Error::config(
                    "replication.role must be standalone, primary, or standby",
                ))
            }
        }
        if !matches!(
            self.sync_mode.to_ascii_lowercase().as_str(),
            "async" | "semi-sync" | "semisync" | "sync"
        ) {
            return Err(crate::Error::config(
                "replication.sync_mode must be async, semi-sync, or sync",
            ));
        }
        if !(1..=Self::MAX_MIN_ACKS).contains(&self.min_acks) {
            return Err(crate::Error::config(format!(
                "replication.min_acks must be between 1 and {}",
                Self::MAX_MIN_ACKS
            )));
        }
        if !(1..=Self::MAX_SYNC_TIMEOUT_MS).contains(&self.sync_timeout_ms) {
            return Err(crate::Error::config(format!(
                "replication.sync_timeout_ms must be between 1 and {}",
                Self::MAX_SYNC_TIMEOUT_MS
            )));
        }
        let action = self.sync_timeout_action.trim();
        if !action.eq_ignore_ascii_case(Self::SYNC_TIMEOUT_WARN)
            && !action.eq_ignore_ascii_case(Self::SYNC_TIMEOUT_FAIL)
        {
            return Err(crate::Error::config(
                "replication.sync_timeout_action must be \"warn\" or \"fail\"",
            ));
        }
        if self.logical_wal_retention_entries > Self::MAX_LOGICAL_WAL_RETENTION_ENTRIES {
            return Err(crate::Error::config(format!(
                "replication.logical_wal_retention_entries must be at most {}",
                Self::MAX_LOGICAL_WAL_RETENTION_ENTRIES
            )));
        }
        if !(1..=3600).contains(&self.startup_timeout_secs) {
            return Err(crate::Error::config(
                "replication.startup_timeout_secs must be between 1 and 3600 seconds",
            ));
        }
        self.max_standby_lag_duration()?;
        let on_unrecoverable = self.on_unrecoverable.trim();
        if !on_unrecoverable.eq_ignore_ascii_case(Self::ON_UNRECOVERABLE_STAY_UP)
            && !on_unrecoverable.eq_ignore_ascii_case(Self::ON_UNRECOVERABLE_EXIT)
        {
            return Err(crate::Error::config(
                "replication.on_unrecoverable must be \"stay-up\" or \"exit\"",
            ));
        }
        if self.replication_port == 0 {
            return Err(crate::Error::config(
                "replication.replication_port must be between 1 and 65535",
            ));
        }
        let source = self.source.trim();
        if !source.eq_ignore_ascii_case(Self::SOURCE_PRIMARY) && !source.eq_ignore_ascii_case(Self::SOURCE_ARCHIVE) {
            return Err(crate::Error::config(
                "replication.source must be \"primary\" or \"archive\"",
            ));
        }
        if self.archive_source.len() > Self::MAX_ARCHIVE_SOURCES {
            return Err(crate::Error::config(format!(
                "replication.archive_source names at most {} directories",
                Self::MAX_ARCHIVE_SOURCES
            )));
        }
        let without_fence = self.promote_without_fence.trim();
        if !without_fence.eq_ignore_ascii_case(Self::PROMOTE_WITHOUT_FENCE_ALLOW)
            && !without_fence.eq_ignore_ascii_case(Self::PROMOTE_WITHOUT_FENCE_REFUSE)
        {
            return Err(crate::Error::config(
                "replication.promote_without_fence must be \"allow\" or \"refuse\"",
            ));
        }
        self.promote_fence_timeout_duration()?;
        for (key, endpoints) in [
            ("primary_host", self.primary_host.iter().collect::<Vec<_>>()),
            ("standby_hosts", self.standby_hosts.iter().collect()),
        ] {
            for endpoint in endpoints {
                validate_replication_endpoint(endpoint)
                    .map_err(|error| crate::Error::config(format!("replication.{key}: {error}")))?;
            }
        }
        self.physical.validate()?;
        self.archive.validate()?;
        self.validate_tls()?;
        if let Some(node_id) = &self.node_id {
            uuid::Uuid::parse_str(node_id)
                .map_err(|error| crate::Error::config(format!("replication.node_id must be a UUID: {error}")))?;
        }
        Ok(())
    }
}

/// Validate a native replication endpoint: `host:port`, `IPv4:port`, or `[IPv6]:port`.
///
/// This intentionally performs no DNS lookup, allowing configuration checks while
/// peers are offline. URLs, unbracketed IPv6, missing ports and port zero are errors.
pub fn validate_replication_endpoint(endpoint: &str) -> crate::Result<()> {
    let invalid = || {
        crate::Error::config(format!(
            "invalid replication endpoint '{endpoint}'; use host:port or [IPv6]:port with a nonzero port"
        ))
    };
    if let Ok(address) = endpoint.parse::<std::net::SocketAddr>() {
        return if address.port() == 0 { Err(invalid()) } else { Ok(()) };
    }
    let (host, port) = endpoint.rsplit_once(':').ok_or_else(invalid)?;
    let valid_host = !host.is_empty()
        && host.len() <= 253
        && !host.chars().all(|c| c.is_ascii_digit() || c == '.')
        && host.strip_suffix('.').unwrap_or(host).split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        });
    if !valid_host || port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    match port.parse::<u16>() {
        Ok(port) if port > 0 => Ok(()),
        _ => Err(invalid()),
    }
}

/// Storage configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    /// Database path (None for in-memory)
    pub path: Option<PathBuf>,
    /// Memory-only mode
    pub memory_only: bool,
    /// Write-ahead log enabled
    pub wal_enabled: bool,
    /// WAL synchronization mode (sync, async, or group_commit)
    pub wal_sync_mode: WalSyncModeConfig,
    /// Maximum memory for cache (bytes)
    pub cache_size: usize,
    /// Compression enabled
    pub compression: CompressionType,
    /// Automatic time-travel versioning enabled (default: true)
    ///
    /// When enabled, all insert/update operations automatically create
    /// versioned snapshots for time-travel queries. This enables AS OF
    /// TIMESTAMP/TRANSACTION/SCN queries with zero configuration.
    ///
    /// Set to false to disable automatic versioning and reduce write overhead
    /// for workloads that don't require time-travel queries.
    pub time_travel_enabled: bool,
    /// W3.2: single-copy latest version. When true, a versioned main-branch
    /// INSERT elides the full `v:` row copy (~65% of INSERT byte volume on the
    /// measured shapes; `W3_2_DESIGN.md` §1) and writes only a flag-bearing
    /// `v_idx:` event; the value is served from `data:` until the row's first
    /// mutation materializes the real `v:`. Only meaningful with
    /// `time_travel_enabled = true` (no version chain is written otherwise).
    ///
    /// Default: true on fresh stores (disabled on legacy pre-Phase-0 stores
    /// lacking the `w3_2_elide_used` sentinel unless `elide_latest_version_on_existing`
    /// is set). Enabling it is a ONE-WAY, release-noted decision: a row
    /// written elided cannot be read by a binary that predates W3.2 (its `AS OF`
    /// at the insert timestamp of a never-mutated elided row mis-resolves — see
    /// `W3_2_DESIGN.md` §4). The downgrade escape hatch is dump/restore, which
    /// re-serializes through logical row values and is format-agnostic. The flag
    /// is per-row and durable, so toggling this off leaves already-elided rows
    /// elided (no migration) and stops eliding new inserts.
    #[serde(default = "default_true")]
    pub elide_latest_version: bool,
    /// Opt-in to enable `elide_latest_version` when opening an existing store
    /// that does not yet carry the `w3_2_elide_used` sentinel.
    ///
    /// Default: false (preserves existing pre-Phase-0 stores unchanged).
    #[serde(default)]
    pub elide_latest_version_on_existing: bool,
    /// Opt-in to write rows using slotted `RowFormatV2` (dual-read is always active).
    ///
    /// Default: false (staged behind opt-in flag while storage upgrade path is finalized).
    #[serde(default)]
    pub row_format_v2: bool,
    /// Query timeout in milliseconds (None for unlimited)
    ///
    /// If set, queries that exceed this duration will be automatically
    /// terminated to prevent resource exhaustion. Applies to the entire
    /// query execution from start to finish.
    ///
    /// Default: None (unlimited)
    /// Recommended: 30000 (30 seconds) for production environments
    pub query_timeout_ms: Option<u64>,
    /// Statement timeout in milliseconds (None for unlimited)
    ///
    /// If set, individual statement operations (e.g., a single scan or join)
    /// that exceed this duration will be terminated. This provides finer-grained
    /// timeout control than query_timeout_ms.
    ///
    /// Default: None (unlimited)
    /// Note: Currently not implemented, reserved for future use
    pub statement_timeout_ms: Option<u64>,
    /// Transaction isolation level
    ///
    /// Controls the visibility of concurrent transaction changes.
    /// Default: ReadCommitted (standard PostgreSQL default)
    ///
    /// `SERIALIZABLE` uses commit-time read-set and predicate validation
    /// when `storage.serializable_policy = "enforce"` (the 5.0 default) — see
    /// [`TransactionIsolation::Serializable`] and
    /// [`StorageConfig::serializable_policy`].
    pub transaction_isolation: TransactionIsolation,
    /// How a request for `SERIALIZABLE` is served (`storage.serializable_policy`).
    ///
    /// * `"enforce"` (default) — full commit-time read-set and predicate validation
    ///   (aborts read-write / write-skew and write-write conflicts with `40001`).
    /// * `"warn"` — deprecated legacy policy: run as snapshot isolation and emit
    ///   a wire `WARNING` plus server-log `WARN`.
    /// * `"error"` — deprecated legacy policy: refuse `BEGIN … ISOLATION LEVEL SERIALIZABLE`.
    ///
    /// Default: `Enforce`.
    pub serializable_policy: SerializablePolicy,
    /// Deprecated, without effect. Partitioning DDL used to be accepted as
    /// schema only, and this setting chose between a warning and a refusal.
    /// Partitioned tables now route, read and enforce their bounds
    /// (docs/compatibility/partitioning.md), so there is nothing left to
    /// choose. The key is still read, with a warning, so an existing
    /// configuration file keeps loading; it will be removed.
    pub partition_policy: PartitionPolicy,
    /// Slow query log threshold in milliseconds (None to disable)
    ///
    /// Queries exceeding this threshold are logged at WARN level with their
    /// SQL text (truncated to 200 chars), duration, and row count.
    ///
    /// Default: Some(1000) (1 second)
    #[serde(default = "default_slow_query_threshold")]
    pub slow_query_threshold_ms: Option<u64>,
    /// Write and fsync per-statement logical WAL entries for fast DML.
    ///
    /// Default: false. Standalone fast DML relies on RocksDB's own WAL for local
    /// recovery and skips the extra logical-WAL RocksDB batch. HA primaries still
    /// append and broadcast logical WAL entries even when this is false. Setting
    /// this to true restores the legacy strict logical-WAL path for every fast
    /// INSERT/UPDATE/DELETE, including a per-statement fsync.
    #[serde(default)]
    pub logical_wal_per_statement: bool,
    /// GH#35: advance the logical-WAL checkpoint to `current_lsn` at a CLEAN
    /// close, after the row counters and the index snapshots are durable. A
    /// store that closed cleanly then leaves nothing the next open could
    /// mistake for redo. Default: true.
    #[serde(default = "default_true")]
    pub wal_checkpoint_on_close: bool,
    /// Flush RocksDB's memtables at a CLEAN close, so the next open has no
    /// RocksDB WAL to replay. An open of an existing store reads it twice (the
    /// read-only encryption preflight, then the writable handle), and each read
    /// replays everything written since the last memtable flush; with this on,
    /// that work happens once, at the shutdown that produced it. Turn it off if
    /// shutdown time matters more than startup time (a large write buffer can
    /// take seconds to flush). A crash never runs it, and nothing is lost
    /// either way. Default: true.
    #[serde(default = "default_true")]
    pub flush_on_close: bool,
    /// GH#35: advance the logical-WAL checkpoint every N appended entries
    /// (0 disables). This bounds the crash window: a process killed without
    /// running `Drop` leaves at most this many entries above the checkpoint.
    /// Default: 524288.
    #[serde(default = "default_wal_checkpoint_interval_entries")]
    pub wal_checkpoint_interval_entries: u64,
    /// GH#35: advance the logical-WAL checkpoint at most this many seconds
    /// after the previous one (0 disables). Default: 120.
    #[serde(default = "default_wal_checkpoint_interval_secs")]
    pub wal_checkpoint_interval_secs: u64,
    /// GH#35: what open-time recovery does with a destructive DDL entry above
    /// the checkpoint. See [`DestructiveDdlReplay`]. Default: `Refuse`.
    #[serde(default)]
    pub wal_replay_destructive_ddl: DestructiveDdlReplay,
    /// Power-loss durability barrier (`durable_commit`) + Option 2 `nano-lgwr`
    /// (`DirectRedoLgwr` pre-allocated `O_DIRECT | O_DSYNC` redo ring):
    /// - `None` (default): Hybrid Auto — enables Option 2 `DirectRedoLgwr`
    ///   when `durable_commit = true`, `wal_enabled = true`, `!memory_only`,
    ///   and `!replication.physical.enabled`; uses Option 1 `"nano-lgwr"`
    ///   dedicated WAL flusher otherwise.
    /// - `Some(true)`: force Option 2 `DirectRedoLgwr` on writable disk stores
    ///   (except physical replication).
    /// - `Some(false)`: keep Option 1 `"nano-lgwr"` WAL flusher only.
    #[serde(default)]
    pub direct_redo_lgwr: Option<bool>,
    /// Open a database whose redo log lost acknowledged commits (it is damaged, or part
    /// of it is gone) without them. By default such an open is refused and changes
    /// nothing. Cannot be set in a configuration file, since it is a decision about one
    /// open: `heliosdb-nano start --accept-redo-loss`, or this field when embedding.
    #[serde(skip)]
    pub accept_redo_loss: bool,
    /// R1.3: fsync the RocksDB WriteBatch at transaction COMMIT, making
    /// commits power-loss durable. RocksDB's leader/follower write groups
    /// amortize one fsync across concurrent committers, so durable-commit
    /// throughput scales with connection count. Default false (process-
    /// crash-safe commits, matching the historical contract); flip per
    /// deployment when power-loss durability is required.
    pub durable_commit: bool,
    /// W3.5: how a snapshot / AS OF / branch read decodes a stored base row
    /// written under an OLDER schema than the current catalog (fewer columns
    /// than the table now has, after `ALTER TABLE ... ADD COLUMN`). Homed here
    /// beside `time_travel_enabled` because it only affects version-resolved
    /// (`AS OF`, open-snapshot) and branch-overlay reads. See
    /// [`SnapshotSchemaEvolution`] and
    /// `docs/plans/PERF_STABILITY_2026_07/W3_5_DESIGN.md`.
    #[serde(default = "default_snapshot_schema_evolution")]
    pub snapshot_schema_evolution: SnapshotSchemaEvolution,
    /// Spec R5.2: the most `ALTER TABLE … ADD COLUMN` with a VOLATILE default
    /// (`random()`, `nextval()`, `gen_random_uuid()`, a function not declared
    /// `IMMUTABLE` or `STABLE`) may rewrite in one atomic write group, in bytes.
    /// Such a default gives every row its own value, so every row is rewritten;
    /// with time travel on the group holds each row two or three times (its image,
    /// its version, a version of its previous image if none was ever written).
    /// Above this the statement is refused (54000), measured before anything
    /// is written, and the way forward is `ADD COLUMN` without a default and an
    /// `UPDATE` in batches. A stable default rewrites nothing and does not read
    /// this. Between 1 MiB and [`MAX_ATOMIC_REWRITE_BYTES`], checked when a file is
    /// loaded; default 256 MiB.
    #[serde(default = "default_max_atomic_rewrite_bytes")]
    pub max_atomic_rewrite_bytes: u64,
    /// R4.3: how long MVCC version history (`v:` / `v_idx:` keys written on
    /// every versioned INSERT/UPDATE/DELETE) is retained before the version
    /// garbage collector may reclaim it.
    ///
    /// Accepts a plain number of seconds (`"86400"`) or a humantime-style
    /// suffix: `"90s"`, `"15m"`, `"24h"`, `"7d"`, `"2w"`.
    ///
    /// Default: `None` = infinite retention = version GC fully disabled
    /// (exactly the pre-R4.3 behavior). Time-travel (`AS OF`) reads older
    /// than the retention window fail with a clear error once GC has
    /// advanced past them, instead of returning wrong data.
    #[serde(default)]
    pub version_retention: Option<String>,
    /// R4.3: background version-GC cycle interval in seconds.
    ///
    /// - `None` (default): automatic — every 300s with `version_retention`,
    ///   else every 60s while history has a disk budget (`history_reserved_bytes`
    ///   or `history_reserved_volume_percent`, which it has by default), else never.
    /// - `Some(0)`: background GC off even with retention or a budget set (history
    ///   is then only reclaimed by explicit `VACUUM VERSIONS`).
    /// - `Some(n)`: run a bounded GC cycle every `n` seconds.
    ///
    /// The worker writes one small key when the database opens and one per cycle.
    #[serde(default)]
    pub version_gc_interval_secs: Option<u64>,
    /// R4.3: maximum number of dead versions reclaimed per background GC
    /// cycle, bounding per-cycle work so the collector never causes latency
    /// spikes. `VACUUM VERSIONS` loops cycles until a full pass completes.
    ///
    /// Default: 50_000.
    #[serde(default = "default_version_gc_max_per_cycle")]
    pub version_gc_max_per_cycle: usize,
    /// Maximum number of snapshots kept in `SnapshotManager`'s in-memory map
    /// (GC evicts oldest eligible entries past this cap while keeping their
    /// on-disk `snapshot:` records for `AS OF` within retention).
    #[serde(default = "default_snapshot_max_in_memory")]
    pub snapshot_max_in_memory: usize,
    /// R1.3 phase 2: group-commit accumulation window in microseconds.
    ///
    /// Durable commits write their batch unsynced and enqueue on the
    /// engine's group committer; the first committer of a generation leads,
    /// accumulates joiners for this window, then issues ONE WAL fsync for
    /// the whole cohort. `0` disables the accumulation wait (commits still
    /// group behind any in-flight fsync). Only meaningful with
    /// `durable_commit = true` (or sessions running
    /// `SET synchronous_commit = on`). Default: 1000 — measured 984-1718
    /// txn/s vs 890-1393 at w=200 on 24-32T durable workloads
    /// (perf/r1_3_p2_runs); at saturation the window hides behind the
    /// in-flight fsync, so the added latency only shows on idle-WAL commits.
    pub group_commit_window_us: u64,
    /// Item 8 (v3.58): direct RocksDB write-path tunables for bulk ingest.
    /// Every field is `None` by default = the built-in literal shown, so
    /// existing configs and the OLTP/`pg35` path are byte-unchanged. Override
    /// only to tune a bulk-load (e.g. the `fast_ingest` profile / a code-KB).
    ///
    /// `None` derives the memtable as 25% of `cache_size` (legacy split);
    /// `Some(n)` sets the write buffer directly AND gives the full `cache_size`
    /// to the block cache — so a write-only ingest gets a large memtable
    /// without over-allocating read cache.
    #[serde(default)]
    pub rocksdb_write_buffer_size: Option<usize>,
    /// `None` = 4.
    #[serde(default)]
    pub rocksdb_max_write_buffer_number: Option<i32>,
    /// `None` = 2.
    #[serde(default)]
    pub rocksdb_min_write_buffer_number_to_merge: Option<i32>,
    /// `None` = 4.
    #[serde(default)]
    pub rocksdb_level0_file_num_compaction_trigger: Option<i32>,
    /// `None` = 4.
    #[serde(default)]
    pub rocksdb_max_background_jobs: Option<i32>,
    /// `None` = 1 MiB (1048576).
    #[serde(default)]
    pub rocksdb_bytes_per_sync: Option<u64>,
    /// Per-transaction read-set memory cap for `SERIALIZABLE` validation (default 4 MiB).
    #[serde(default = "default_serializable_read_set_limit")]
    pub serializable_read_set_limit: usize,
    /// Engine-wide committed write-log memory cap for `SERIALIZABLE` validation (default 64 MiB).
    #[serde(default = "default_serializable_write_log_limit")]
    pub serializable_write_log_limit: usize,
    /// Maximum transparent retries for single-statement autocommit writes on `40001` (default 3).
    #[serde(default = "default_serializable_autocommit_retries")]
    pub serializable_autocommit_retries: usize,
    /// Reserved disk budget in bytes for MVCC row history (`v:` / `v_idx:`).
    /// Written into new data directories at creation; existing directories
    /// without a persisted budget keep unbounded history unless configured.
    #[serde(default = "default_history_reserved_bytes")]
    pub history_reserved_bytes: Option<u64>,
    /// Optional percentage of volume capacity (`0.0..=100.0`) reserved for row history.
    #[serde(default)]
    pub history_reserved_volume_percent: Option<f64>,
    /// Fill fraction (`0.0..=1.0`) of the history budget at which an early `WARN` is logged.
    #[serde(default = "default_history_warn_fill_ratio")]
    pub history_warn_fill_ratio: f64,
    /// Default storage mode for newly created branches (`soft`, `hard`, `eager`, `adaptive`, `ephemeral`).
    /// Auto-falls back to `eager` for MVCC-backed modes when `time_travel_enabled = false`.
    #[serde(default = "default_branch_mode")]
    pub branch_mode: String,
    /// Threshold of post-fork modified rows on `main` that triggers background table hydration in `adaptive` mode.
    #[serde(default = "default_branch_hydrate_threshold_rows")]
    pub branch_hydrate_threshold_rows: usize,
    /// Background clone rate limit in MiB/s (`0` = unlimited) for `hard` detach and `adaptive` hydration.
    #[serde(default = "default_branch_detach_rate_limit_mb_sec")]
    pub branch_detach_rate_limit_mb_sec: u64,
    /// Background HWM sweep interval in seconds (`0` disables periodic sweep; query-time & close/drop HWM remain active).
    #[serde(default = "default_branch_hwm_interval_secs")]
    pub branch_hwm_interval_secs: u64,
    /// Default lifetime for `CREATE EPHEMERAL BRANCH` when `WITH (expires_in = ...)` is omitted.
    #[serde(default = "default_branch_ephemeral_ttl")]
    pub branch_ephemeral_default_ttl: String,
    /// Maximum RocksDB parallel subcompactions per compaction job (`None` = 2).
    #[serde(default)]
    pub rocksdb_max_subcompactions: Option<u32>,
    /// Optional RocksDB background compaction write rate limit in MiB/s (`None` = unlimited).
    #[serde(default)]
    pub rocksdb_compaction_rate_limit_mb_sec: Option<u64>,
    /// True when `durable_commit` was explicitly specified by config/profile rather than defaulted.
    #[serde(skip)]
    pub durable_commit_explicit: bool,
    /// `[storage]` keys explicitly set in the loaded TOML document.
    #[serde(skip)]
    pub explicit_storage_keys: Vec<String>,
}

fn default_history_reserved_bytes() -> Option<u64> {
    Some(512 * 1024 * 1024)
}

fn default_history_warn_fill_ratio() -> f64 {
    0.80
}

fn default_branch_mode() -> String {
    "soft".to_string()
}

fn default_branch_hydrate_threshold_rows() -> usize {
    4096
}

fn default_branch_detach_rate_limit_mb_sec() -> u64 {
    64
}

fn default_branch_hwm_interval_secs() -> u64 {
    5
}

fn default_branch_ephemeral_ttl() -> String {
    "1h".to_string()
}

fn default_serializable_read_set_limit() -> usize {
    4 * 1024 * 1024
}

fn default_serializable_write_log_limit() -> usize {
    64 * 1024 * 1024
}

fn default_serializable_autocommit_retries() -> usize {
    3
}

fn default_slow_query_threshold() -> Option<u64> {
    Some(1000)
}

fn default_true() -> bool {
    true
}

fn default_wal_checkpoint_interval_entries() -> u64 {
    524_288
}

fn default_wal_checkpoint_interval_secs() -> u64 {
    120
}

fn default_snapshot_schema_evolution() -> SnapshotSchemaEvolution {
    SnapshotSchemaEvolution::Versioned
}

/// The largest `[storage] max_atomic_rewrite_bytes` accepted. One rewrite is one
/// write group, and a physical standby refuses a group past
/// `replication::physical::MAX_BATCH_BYTES`, so this stays below that (asserted
/// there), with room for what shares the group.
pub const MAX_ATOMIC_REWRITE_BYTES: u64 = 2 * 1024 * 1024 * 1024;

fn default_max_atomic_rewrite_bytes() -> u64 {
    256 * 1024 * 1024
}

/// W3.5: how a base-table scan shapes a stored row that was written under an
/// OLDER schema than the current catalog, when a version-resolved (`AS OF` /
/// open-snapshot) or branch-forked read surfaces the pre-ALTER tuple. The row
/// can be narrower than the current catalog (a later `ADD COLUMN`) or wider (a
/// later `DROP COLUMN`, which rewrites `data:` in place with no new version and
/// does not touch a branch's `bdata:`, so an old/forked wide row survives).
///
/// The `"versioned"` value (Stage 2: resolve the schema as-of the snapshot) is
/// reserved and rejected at config parse until implemented.
/// GH#35: what OPEN-TIME RECOVERY does with a destructive DDL entry
/// (`DropTable`, `Truncate`, `RenameTable`) that sits strictly above the
/// durable `wal:checkpoint`.
///
/// Open recovery cannot tell an entry whose effect is already in the store
/// (history) from one whose data write was lost (genuine redo); a clean close
/// and a crash are indistinguishable at open. Re-executing history destroys
/// live rows — the GH#35 data-loss reproduction — while skipping genuine redo
/// loses at most an operation the client was never told had committed.
///
/// * `"refuse"` (default) — skip the entry, log an ERROR naming the table, the
///   LSN and the data directory, and leave the store intact. An operator can
///   re-issue a legitimate post-crash DROP/RENAME; applying it can destroy
///   rows irreversibly.
/// * `"warn"` — today's behaviour: WARN with the current row count, then
///   apply.
/// * `"apply"` — apply silently, for a deliberate operator-driven redo.
///
/// Standby replication is NOT affected: a standby applying the primary's
/// `DROP TABLE` of a populated table is normal and stays silent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum DestructiveDdlReplay {
    #[default]
    Refuse,
    Warn,
    Apply,
}

impl<'de> Deserialize<'de> for DestructiveDdlReplay {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        match raw.as_str() {
            "refuse" => Ok(DestructiveDdlReplay::Refuse),
            "warn" => Ok(DestructiveDdlReplay::Warn),
            "apply" => Ok(DestructiveDdlReplay::Apply),
            other => Err(serde::de::Error::custom(format!(
                "invalid storage.wal_replay_destructive_ddl '{}': expected \"refuse\", \"warn\" \
                 or \"apply\"",
                other
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotSchemaEvolution {
    /// Decode at the row's stored arity. Projecting a column the row predates
    /// raises "Column index N out of bounds in tuple" (pre-W3.5 behavior).
    /// Retained as a rollback for any consumer keyed on that error.
    Strict,
    /// Stage 1: shape a row version to the current catalog width. A short one
    /// (post-`ADD COLUMN`) reads the column's missing value, or `NULL` when it
    /// has none (spec R5.2), as PostgreSQL's old tuples do. A row WIDER than the catalog
    /// (post-`DROP COLUMN`: a resolved old version or an un-rewritten branch
    /// fork) is TRUNCATED to the current width, matching the pre-W3.5 projection
    /// — it is legitimate schema evolution, not corruption.
    NullPad,
    /// Stage 2 (5.0 default): resolve `AS OF` queries against versioned `cath:`
    /// catalog history at timestamps >= `meta:catalog_history_since`, falling
    /// back to `NullPad` for older history and ordinary MVCC snapshots.
    Versioned,
}

impl<'de> Deserialize<'de> for SnapshotSchemaEvolution {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        match raw.as_str() {
            "strict" => Ok(SnapshotSchemaEvolution::Strict),
            "null_pad" => Ok(SnapshotSchemaEvolution::NullPad),
            "versioned" => Ok(SnapshotSchemaEvolution::Versioned),
            other => Err(serde::de::Error::custom(format!(
                "invalid storage.snapshot_schema_evolution '{}': expected \"strict\", \"null_pad\", or \"versioned\"",
                other
            ))),
        }
    }
}

fn default_version_gc_max_per_cycle() -> usize {
    50_000
}

fn default_snapshot_max_in_memory() -> usize {
    524_288
}

impl StorageConfig {
    /// Spec R5.2: the settings of this section that a typo could make harmful.
    pub fn validate(&self) -> crate::Result<()> {
        if self.snapshot_max_in_memory == 0 {
            return Err(crate::Error::config(
                "storage.snapshot_max_in_memory must be at least 1, got 0",
            ));
        }
        const MIN: u64 = 1024 * 1024;
        if !(MIN..=MAX_ATOMIC_REWRITE_BYTES).contains(&self.max_atomic_rewrite_bytes) {
            return Err(crate::Error::config(format!(
                "storage.max_atomic_rewrite_bytes must be between {MIN} and {MAX_ATOMIC_REWRITE_BYTES}, got {}",
                self.max_atomic_rewrite_bytes
            )));
        }
        if crate::storage::BranchStorageMode::parse(&self.branch_mode).is_none() {
            return Err(crate::Error::config(format!(
                "invalid storage.branch_mode '{}': expected \"soft\" (alias \"mvcc\"), \"hard\" (alias \"detached\"), \"eager\" (alias \"eager_cow\"), \"adaptive\", or \"ephemeral\"",
                self.branch_mode
            )));
        }
        let ttl_secs = parse_retention_duration_secs(&self.branch_ephemeral_default_ttl).map_err(|_| {
            crate::Error::config(format!(
                "invalid storage.branch_ephemeral_default_ttl '{}': expected duration e.g. \"15m\", \"1h\", or \"24h\"",
                self.branch_ephemeral_default_ttl
            ))
        })?;
        if ttl_secs == 0 {
            return Err(crate::Error::config(
                "storage.branch_ephemeral_default_ttl must be greater than 0s",
            ));
        }
        Ok(())
    }

    /// R4.3: parse `version_retention` into seconds. `None` = infinite
    /// retention (version GC disabled). Errors on unparseable values so a
    /// misconfigured retention never silently disables (or enables) GC.
    pub fn version_retention_secs(&self) -> crate::Result<Option<u64>> {
        match &self.version_retention {
            None => Ok(None),
            Some(raw) => parse_retention_duration_secs(raw).map(Some),
        }
    }

    /// R4.3: effective background GC interval in seconds (0 = no worker).
    /// See `version_gc_interval_secs` field docs for the `None`/`Some(0)`
    /// semantics.
    pub fn effective_version_gc_interval_secs(&self) -> crate::Result<u64> {
        let has_retention = self.version_retention_secs()?.is_some();
        let has_budget = (!self.memory_only && self.history_reserved_bytes.is_some())
            || self.history_reserved_volume_percent.is_some();
        if !has_retention && !has_budget {
            return Ok(self.version_gc_interval_secs.unwrap_or(0));
        }
        Ok(self
            .version_gc_interval_secs
            .unwrap_or(if has_retention { 300 } else { 60 }))
    }
}

/// Parse a humantime-style duration into whole seconds: plain seconds
/// (`"900"`) or a single `s`/`m`/`h`/`d`/`w` suffix (`"90s"`, `"15m"`,
/// `"24h"`, `"7d"`, `"2w"`).
pub fn parse_retention_duration_secs(raw: &str) -> crate::Result<u64> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(crate::Error::config(
            "storage.version_retention is empty; use e.g. \"24h\", \"7d\" or a number of seconds",
        ));
    }
    let (digits, multiplier) = match s.chars().last() {
        Some('s') | Some('S') => (&s[..s.len() - 1], 1u64),
        Some('m') | Some('M') => (&s[..s.len() - 1], 60u64),
        Some('h') | Some('H') => (&s[..s.len() - 1], 3_600u64),
        Some('d') | Some('D') => (&s[..s.len() - 1], 86_400u64),
        Some('w') | Some('W') => (&s[..s.len() - 1], 604_800u64),
        _ => (s, 1u64),
    };
    let value: u64 = digits.trim().parse().map_err(|_| {
        crate::Error::config(format!(
            "invalid storage.version_retention '{}': expected seconds or <n>[s|m|h|d|w]",
            raw
        ))
    })?;
    value
        .checked_mul(multiplier)
        .ok_or_else(|| crate::Error::config(format!("storage.version_retention '{}' overflows u64 seconds", raw)))
}

/// Parse a byte size: plain bytes (`"123"`, `"123B"`) or a whole number with a
/// unit — `K`/`KB`/`KiB`, `M`/`MB`/`MiB`, `G`/`GB`/`GiB`, `T`/`TB`/`TiB` —
/// matched case-insensitively, with optional whitespace around the unit.
///
/// Every unit is binary (`K` = 1024) whichever spelling is used: these sizes cap
/// disk use and are compared against `statvfs` block counts, and a `"16GB"`
/// that quietly meant 10^9-byte gigabytes would undershoot the operator's
/// intent by 7%. `"unlimited"` is not a size; settings that allow it parse with
/// [`parse_byte_size_or_unlimited`].
///
/// Not wired to a setting yet, so errors quote the value; callers add the
/// setting name.
pub fn parse_byte_size(raw: &str) -> crate::Result<u64> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(crate::Error::config(
            "byte size is empty; use e.g. \"512MiB\", \"16GiB\" or a number of bytes",
        ));
    }
    let invalid = || {
        crate::Error::config(format!(
            "invalid byte size '{}': expected <n>[B|K|KB|KiB|M|MB|MiB|G|GB|GiB|T|TB|TiB]",
            raw
        ))
    };
    let (digits, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let shift = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 0,
        "k" | "kb" | "kib" => 10,
        "m" | "mb" | "mib" => 20,
        "g" | "gb" | "gib" => 30,
        "t" | "tb" | "tib" => 40,
        _ => return Err(invalid()),
    };
    if digits.is_empty() {
        return Err(invalid());
    }
    let overflow = || crate::Error::config(format!("byte size '{}' overflows u64 bytes", raw));
    // `digits` is non-empty ASCII digits, so the only way `parse` fails is a
    // number too large for u64 — the same overflow as the unit multiplication.
    let value: u64 = digits.parse().map_err(|_| overflow())?;
    value.checked_mul(1u64 << shift).ok_or_else(overflow)
}

/// [`parse_byte_size`] for settings where `"unlimited"` (any case) means "no
/// cap": `None` instead of an error.
pub fn parse_byte_size_or_unlimited(raw: &str) -> crate::Result<Option<u64>> {
    if raw.trim().eq_ignore_ascii_case("unlimited") {
        return Ok(None);
    }
    parse_byte_size(raw).map(Some)
}

/// The untouched default of the deprecated `[server] idle_timeout_secs` key.
/// `ConnectionTimeouts::from_server_config` honours that key as
/// `idle_session_timeout` ONLY when it was explicitly changed from this value —
/// the default must not start closing idle sessions on upgrade (GH#28).
pub const LEGACY_IDLE_TIMEOUT_SECS_DEFAULT: u64 = 300;

fn default_idle_timeout_secs() -> u64 {
    LEGACY_IDLE_TIMEOUT_SECS_DEFAULT // 5 minutes
}

fn default_authentication_timeout() -> String {
    "60s".to_string() // PostgreSQL default
}

fn default_guc_duration_off() -> String {
    "0".to_string() // 0 = disabled / OS default (PostgreSQL semantics)
}

/// Default `[server] close_timeout` (sprinter 263befdf85ca): long enough for a
/// live peer to read one FATAL, short enough that a peer which has stopped
/// reading cannot hold its connection slot.
fn default_close_timeout() -> String {
    "5s".to_string()
}

fn default_max_connections_warn_percent() -> u8 {
    80
}

/// PQ hybrid key exchange (`X25519MLKEM768`) is offered by default once TLS
/// is enabled — same default-on posture as AWS, MySQL 26.7 and CockroachDB's
/// own "quantum-ready TLS".
fn default_tls_post_quantum() -> bool {
    true
}

fn default_copy_max_buffered_rows() -> usize {
    10_000_000 // generous cap on rows buffered per COPY FROM STDIN; 0 disables
}

fn default_copy_max_record_bytes() -> usize {
    1_073_741_824 // 1 GiB per in-progress COPY record (PG's own per-field limit); 0 disables
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            path: Some(PathBuf::from("./heliosdb-data")),
            memory_only: false,
            wal_enabled: true,
            wal_sync_mode: WalSyncModeConfig::Sync, // Safest default for single-user workloads
            cache_size: 512 * 1024 * 1024,          // 512 MB
            compression: CompressionType::Zstd,
            time_travel_enabled: true,              // Enable by default for zero-config transparency
            elide_latest_version: true,             // W3.2 / N-L17: single-copy latest version ON by default for fresh stores
            elide_latest_version_on_existing: false, // Preserve existing pre-Phase-0 stores unless opted in
            row_format_v2: false,                   // N-L17 Phase 1: dual-read active, writes opt-in
            query_timeout_ms: None,      // Unlimited by default
            statement_timeout_ms: None,  // Unlimited by default
            transaction_isolation: TransactionIsolation::ReadCommitted, // PostgreSQL default
            serializable_policy: SerializablePolicy::Enforce,
            partition_policy: PartitionPolicy::Warn,
            slow_query_threshold_ms: Some(1000), // 1 second default
            logical_wal_per_statement: false,    // rely on RocksDB WAL at commit (see field docs)
            wal_checkpoint_on_close: true,       // GH#35: a clean close leaves nothing to redo
            flush_on_close: true,                // the next open has no RocksDB WAL to replay
            wal_checkpoint_interval_entries: 524_288,
            wal_checkpoint_interval_secs: 120,
            wal_replay_destructive_ddl: DestructiveDdlReplay::Refuse,
            direct_redo_lgwr: None,
            accept_redo_loss: false,
            durable_commit: false,
            snapshot_schema_evolution: SnapshotSchemaEvolution::Versioned,
            max_atomic_rewrite_bytes: default_max_atomic_rewrite_bytes(),
            version_retention: None,        // infinite retention: version GC disabled (R4.3)
            version_gc_interval_secs: None, // auto: 300s with a retention, 60s with a budget
            version_gc_max_per_cycle: default_version_gc_max_per_cycle(),
            snapshot_max_in_memory: default_snapshot_max_in_memory(),
            group_commit_window_us: 1000,
            // Item 8: None = built-in RocksDB literals (no behavior change).
            rocksdb_write_buffer_size: None,
            rocksdb_max_write_buffer_number: None,
            rocksdb_min_write_buffer_number_to_merge: None,
            rocksdb_level0_file_num_compaction_trigger: None,
            rocksdb_max_background_jobs: None,
            rocksdb_bytes_per_sync: None,
            serializable_read_set_limit: default_serializable_read_set_limit(),
            serializable_write_log_limit: default_serializable_write_log_limit(),
            serializable_autocommit_retries: default_serializable_autocommit_retries(),
            history_reserved_bytes: default_history_reserved_bytes(),
            history_reserved_volume_percent: None,
            history_warn_fill_ratio: default_history_warn_fill_ratio(),
            branch_mode: default_branch_mode(),
            branch_hydrate_threshold_rows: default_branch_hydrate_threshold_rows(),
            branch_detach_rate_limit_mb_sec: default_branch_detach_rate_limit_mb_sec(),
            branch_hwm_interval_secs: default_branch_hwm_interval_secs(),
            branch_ephemeral_default_ttl: default_branch_ephemeral_ttl(),
            rocksdb_max_subcompactions: None,
            rocksdb_compaction_rate_limit_mb_sec: None,
            durable_commit_explicit: false,
            explicit_storage_keys: Vec::new(),
        }
    }
}

/// Named configuration profile (D3): a one-key bundle of durability,
/// memory, concurrency, and workload-class defaults. See [`Config::profile`]
/// for precedence semantics.
///
/// What a profile trades is durability, caching, and history — never correctness.
/// PRIMARY KEY, UNIQUE, FOREIGN KEY and CHECK are enforced identically under
/// every profile. Any new profile MUST keep enforcement invariant and ONLY touch
/// live, wired engine settings (never anything in [`INERT_KEYS`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProfileConfig {
    /// `wal_sync_mode = "sync"`, `time_travel_enabled = true`, `durable_commit = true`.
    /// Strictest durability for single-writer or compliance workloads.
    Safe,
    /// High-concurrency durable OLTP (`pgbench`, SaaS APIs, e-commerce):
    /// `wal_sync_mode = "group_commit"`, `durable_commit = true`, `1 GiB` cache,
    /// `max_connections = 256`, `result_cache` off.
    Oltp,
    /// `wal_sync_mode = "group_commit"`, `time_travel_enabled = true`.
    /// Batches WAL syncs across writers while preserving explicit `durable_commit`.
    Balanced,
    /// Read-dominant web/CMS/catalog/dashboard workloads:
    /// `group_commit`, `durable_commit = true`, `2 GiB` cache, `64 MiB` result cache
    /// (`2 MiB` max entry), `max_connections = 256`.
    #[serde(rename = "read_heavy", alias = "read-heavy", alias = "web")]
    ReadHeavy,
    /// Reporting, wide joins & HTAP aggregations:
    /// `group_commit`, `durable_commit = true`, `2 GiB` cache, `8` background jobs,
    /// `4` subcompactions, `join_memory_limit_mb = 4096`.
    #[serde(rename = "analytics", alias = "olap", alias = "htap")]
    Analytics,
    /// High-recall HNSW/PQ vector & hybrid search:
    /// `group_commit`, `durable_commit = true`, `2 GiB` cache, `hnsw_m = 32`,
    /// `hnsw_ef_construction = 400`, `enable_pq = true`, `max_connections = 128`.
    #[serde(rename = "vector", alias = "rag")]
    Vector,
    /// AI-agent workload bundle (D6): `wal_sync_mode = "group_commit"`,
    /// `time_travel_enabled = true` for `AS OF` branch anchors, time travel,
    /// and chatty tool-call writes.
    Agent,
    /// Memory/disk-constrained containers, edge nodes & sidecars:
    /// `group_commit`, `durable_commit = true`, `64 MiB` block/row cache,
    /// `16 MiB` RocksDB write buffer (`2` max), `1` subcompaction, `24h` version
    /// retention, `join_memory_limit_mb = 128`, `max_connections = 64`.
    #[serde(rename = "edge", alias = "low_memory", alias = "low-memory")]
    Edge,
    /// `wal_sync_mode = "group_commit"`, `time_travel_enabled = false`,
    /// `durable_commit = false`. Process-crash-safe writes for staging/CI.
    Fast,
    /// Regenerable bulk-ingest bundle (v3.58): `wal_sync_mode = "async"`,
    /// `time_travel_enabled = false`, `durable_commit = false`, `lz4`, `2 GiB`
    /// cache, `256 MiB` write buffer, `L0 trigger = 16`, `4` subcompactions, plus
    /// code-index overrides.
    #[serde(rename = "fast_ingest", alias = "fast-ingest")]
    FastIngest,
}

/// Bundled configuration values a profile applies (`None` = leave field untouched).
pub(crate) struct ProfileBundle {
    pub wal_sync_mode: WalSyncModeConfig,
    pub time_travel_enabled: bool,
    pub durable_commit: Option<bool>,
    pub compression: Option<CompressionType>,
    pub cache_size: Option<usize>,
    pub version_retention: Option<&'static str>,
    pub rocksdb_write_buffer_size: Option<usize>,
    pub rocksdb_max_write_buffer_number: Option<i32>,
    pub rocksdb_level0_file_num_compaction_trigger: Option<i32>,
    pub rocksdb_max_background_jobs: Option<i32>,
    pub rocksdb_max_subcompactions: Option<u32>,
    pub result_cache_max_bytes: Option<usize>,
    pub result_cache_max_entry_bytes: Option<usize>,
    pub join_memory_limit_mb: Option<usize>,
    pub max_connections: Option<usize>,
    pub hnsw_m: Option<usize>,
    pub hnsw_ef_construction: Option<usize>,
    pub enable_pq: Option<bool>,
}

impl ProfileBundle {
    const fn new(wal_sync_mode: WalSyncModeConfig, time_travel_enabled: bool) -> Self {
        Self {
            wal_sync_mode,
            time_travel_enabled,
            durable_commit: None,
            compression: None,
            cache_size: None,
            version_retention: None,
            rocksdb_write_buffer_size: None,
            rocksdb_max_write_buffer_number: None,
            rocksdb_level0_file_num_compaction_trigger: None,
            rocksdb_max_background_jobs: None,
            rocksdb_max_subcompactions: None,
            result_cache_max_bytes: None,
            result_cache_max_entry_bytes: None,
            join_memory_limit_mb: None,
            max_connections: None,
            hnsw_m: None,
            hnsw_ef_construction: None,
            enable_pq: None,
        }
    }
}

/// Code-index overrides a profile recommends for the ingest path. Lives in
/// `config.rs` (always compiled, no `code-graph` dependency) so an external
/// indexer plugin can read the engine's recommended values instead of
/// re-hardcoding them, then map them onto its `CodeIndexOptions`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodeIndexProfileDefaults {
    pub skip_symbol_refs: bool,
    pub skip_cross_file_resolve: bool,
    pub chunk_size: Option<usize>,
}

impl ProfileConfig {
    /// All built-in workload profiles in documentation display order.
    pub const ALL: &'static [ProfileConfig] = &[
        ProfileConfig::Safe,
        ProfileConfig::Oltp,
        ProfileConfig::Balanced,
        ProfileConfig::ReadHeavy,
        ProfileConfig::Analytics,
        ProfileConfig::Vector,
        ProfileConfig::Agent,
        ProfileConfig::Edge,
        ProfileConfig::Fast,
        ProfileConfig::FastIngest,
    ];

    /// Parse a profile name or alias case-insensitively.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "safe" => Some(Self::Safe),
            "oltp" => Some(Self::Oltp),
            "balanced" => Some(Self::Balanced),
            "read_heavy" | "read-heavy" | "web" => Some(Self::ReadHeavy),
            "analytics" | "olap" | "htap" => Some(Self::Analytics),
            "vector" | "rag" => Some(Self::Vector),
            "agent" => Some(Self::Agent),
            "edge" | "low_memory" | "low-memory" => Some(Self::Edge),
            "fast" => Some(Self::Fast),
            "fast_ingest" | "fast-ingest" => Some(Self::FastIngest),
            _ => None,
        }
    }

    /// Lowercase canonical name as written in TOML and CLI `--profile`.
    pub fn as_str(&self) -> &'static str {
        match self {
            ProfileConfig::Safe => "safe",
            ProfileConfig::Oltp => "oltp",
            ProfileConfig::Balanced => "balanced",
            ProfileConfig::ReadHeavy => "read_heavy",
            ProfileConfig::Analytics => "analytics",
            ProfileConfig::Vector => "vector",
            ProfileConfig::Agent => "agent",
            ProfileConfig::Edge => "edge",
            ProfileConfig::Fast => "fast",
            ProfileConfig::FastIngest => "fast_ingest",
        }
    }

    /// Accepted aliases alongside the canonical name.
    pub fn aliases(&self) -> &'static [&'static str] {
        match self {
            ProfileConfig::ReadHeavy => &["read-heavy", "web"],
            ProfileConfig::Analytics => &["olap", "htap"],
            ProfileConfig::Vector => &["rag"],
            ProfileConfig::Edge => &["low_memory", "low-memory"],
            ProfileConfig::FastIngest => &["fast-ingest"],
            _ => &[],
        }
    }

    /// Short human label for the target workload class.
    pub fn workload_class(&self) -> &'static str {
        match self {
            ProfileConfig::Safe => "Default durable OLTP / compliance",
            ProfileConfig::Oltp => "High-concurrency OLTP (pgbench, SaaS, checkout)",
            ProfileConfig::Balanced => "General multi-writer apps with AS OF history",
            ProfileConfig::ReadHeavy => "Web, CMS, APIs & repeated-read dashboards",
            ProfileConfig::Analytics => "Reporting, wide joins & HTAP aggregates",
            ProfileConfig::Vector => "High-recall HNSW/PQ vector & RAG search",
            ProfileConfig::Agent => "AI coding agents, MCP sandboxes & tool loops",
            ProfileConfig::Edge => "Low-RAM containers, edge nodes & sidecars",
            ProfileConfig::Fast => "CI / staging / process-crash-safe speed",
            ProfileConfig::FastIngest => "Rebuildable bulk imports & code-KB indexing",
        }
    }

    /// Concise summary of the settings this profile activates.
    pub fn summary(&self) -> &'static str {
        match self {
            ProfileConfig::Safe => "sync WAL, durable_commit=on, time_travel=on, result_cache=off",
            ProfileConfig::Oltp => "group_commit, durable_commit=on, 1 GiB cache, 256 conns, result_cache=off",
            ProfileConfig::Balanced => "group_commit, time_travel=on, preserves server/file durable_commit",
            ProfileConfig::ReadHeavy => "group_commit, durable_commit=on, 2 GiB cache, 64 MiB result_cache, 256 conns",
            ProfileConfig::Analytics => "group_commit, durable_commit=on, 2 GiB cache, 4 GiB join mem, 8 bg jobs",
            ProfileConfig::Vector => "group_commit, durable_commit=on, 2 GiB cache, HNSW M=32/ef=400, PQ on",
            ProfileConfig::Agent => "group_commit, time_travel=on (AS OF branch anchors + tool-call writes)",
            ProfileConfig::Edge => "group_commit, durable_commit=on, 64 MiB cache, 16 MiB memtable, 24h retention",
            ProfileConfig::Fast => "group_commit, time_travel=off, durable_commit=off",
            ProfileConfig::FastIngest => {
                "async WAL, time_travel=off, durable_commit=off, lz4, 2 GiB cache, 256 MiB memtable"
            }
        }
    }

    /// Render a minimal, strict-clean starter `heliosdb.toml` for this profile.
    pub fn render_starter_toml(&self) -> String {
        let name = self.as_str();
        let workload = self.workload_class();
        let summary = self.summary();
        format!(
            "# HeliosDB-Nano starter config — workload profile: \"{name}\"\n\
             # Workload : {workload}\n\
             # Bundle   : {summary}\n\
             #\n\
             # Explicit keys in [storage], [performance], [server], or [vector] override\n\
             # the profile defaults above, and CLI flags override this file.\n\
             profile = \"{name}\"\n\
             \n\
             [server]\n\
             # listen_addr = \"127.0.0.1\"\n\
             # port = 5432\n\
             \n\
             [storage]\n\
             # path = \"./heliosdb-data\"\n"
        )
    }

    /// Code-index overrides recommended when ingesting under this profile.
    /// `None` for non-ingest profiles (no change to indexing behavior). An
    /// external indexer reads this and applies it to its `CodeIndexOptions`,
    /// keeping the values single-sourced in the engine.
    pub fn code_index_overrides(&self) -> Option<CodeIndexProfileDefaults> {
        match self {
            ProfileConfig::FastIngest => Some(CodeIndexProfileDefaults {
                skip_symbol_refs: true,
                skip_cross_file_resolve: true,
                chunk_size: Some(2000),
            }),
            _ => None,
        }
    }

    pub(crate) fn bundle(&self) -> ProfileBundle {
        match self {
            ProfileConfig::Safe => {
                let mut b = ProfileBundle::new(WalSyncModeConfig::Sync, true);
                b.durable_commit = Some(true);
                b
            }
            ProfileConfig::Oltp => {
                let mut b = ProfileBundle::new(WalSyncModeConfig::GroupCommit, true);
                b.durable_commit = Some(true);
                b.cache_size = Some(1024 * 1024 * 1024);
                b.rocksdb_max_subcompactions = Some(2);
                b.result_cache_max_bytes = Some(0);
                b.max_connections = Some(256);
                b
            }
            ProfileConfig::Balanced => ProfileBundle::new(WalSyncModeConfig::GroupCommit, true),
            ProfileConfig::ReadHeavy => {
                let mut b = ProfileBundle::new(WalSyncModeConfig::GroupCommit, true);
                b.durable_commit = Some(true);
                b.cache_size = Some(2 * 1024 * 1024 * 1024);
                b.result_cache_max_bytes = Some(64 * 1024 * 1024);
                b.result_cache_max_entry_bytes = Some(2 * 1024 * 1024);
                b.max_connections = Some(256);
                b
            }
            ProfileConfig::Analytics => {
                let mut b = ProfileBundle::new(WalSyncModeConfig::GroupCommit, true);
                b.durable_commit = Some(true);
                b.cache_size = Some(2 * 1024 * 1024 * 1024);
                b.rocksdb_max_background_jobs = Some(8);
                b.rocksdb_max_subcompactions = Some(4);
                b.join_memory_limit_mb = Some(4096);
                b.result_cache_max_bytes = Some(0);
                b
            }
            ProfileConfig::Vector => {
                let mut b = ProfileBundle::new(WalSyncModeConfig::GroupCommit, true);
                b.durable_commit = Some(true);
                b.cache_size = Some(2 * 1024 * 1024 * 1024);
                b.hnsw_m = Some(32);
                b.hnsw_ef_construction = Some(400);
                b.enable_pq = Some(true);
                b.max_connections = Some(128);
                b.result_cache_max_bytes = Some(0);
                b
            }
            ProfileConfig::Agent => ProfileBundle::new(WalSyncModeConfig::GroupCommit, true),
            ProfileConfig::Edge => {
                let mut b = ProfileBundle::new(WalSyncModeConfig::GroupCommit, true);
                b.durable_commit = Some(true);
                b.version_retention = Some("24h");
                b.cache_size = Some(64 * 1024 * 1024);
                b.rocksdb_write_buffer_size = Some(16 * 1024 * 1024);
                b.rocksdb_max_write_buffer_number = Some(2);
                b.rocksdb_max_background_jobs = Some(2);
                b.rocksdb_max_subcompactions = Some(1);
                b.join_memory_limit_mb = Some(128);
                b.result_cache_max_bytes = Some(0);
                b.max_connections = Some(64);
                b
            }
            ProfileConfig::Fast => {
                let mut b = ProfileBundle::new(WalSyncModeConfig::GroupCommit, false);
                b.durable_commit = Some(false);
                b
            }
            ProfileConfig::FastIngest => {
                let mut b = ProfileBundle::new(WalSyncModeConfig::Async, false);
                b.durable_commit = Some(false);
                b.compression = Some(CompressionType::Lz4);
                b.cache_size = Some(2 * 1024 * 1024 * 1024);
                b.rocksdb_write_buffer_size = Some(256 * 1024 * 1024);
                b.rocksdb_level0_file_num_compaction_trigger = Some(16);
                b.rocksdb_max_subcompactions = Some(4);
                b.result_cache_max_bytes = Some(0);
                b
            }
        }
    }
}

/// WAL synchronization mode configuration
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalSyncModeConfig {
    /// Synchronous - fsync on every write (safest, slowest)
    Sync,
    /// Asynchronous - OS-managed flush (faster, less safe)
    Async,
    /// Group commit - batch multiple operations (balanced)
    GroupCommit,
}

/// Compression type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompressionType {
    /// No compression
    #[serde(alias = "none")]
    None,
    /// Zstandard compression (recommended)
    #[serde(alias = "zstd")]
    Zstd,
    /// LZ4 compression (faster, lower ratio)
    #[serde(alias = "lz4")]
    Lz4,
}

/// Transaction isolation level
///
/// Controls how transactions see concurrent changes from other transactions:
/// `ReadCommitted` (per-statement snapshot), `RepeatableRead` (snapshot
/// isolation with first-committer-wins write-write conflict detection), and
/// `Serializable` (serializable snapshot isolation with read-set and predicate
/// validation when `storage.serializable_policy = "enforce"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TransactionIsolation {
    /// Read Uncommitted (maps to ReadCommitted; dirty reads are never served).
    #[serde(alias = "read_uncommitted", alias = "read uncommitted")]
    ReadUncommitted,
    /// Read Committed (PostgreSQL default): each statement sees a fresh
    /// snapshot at statement start.
    #[serde(alias = "read_committed", alias = "read committed")]
    ReadCommitted,
    /// Repeatable Read (snapshot isolation): one snapshot taken at transaction
    /// start, with first-committer-wins write-write validation (`40001`).
    #[serde(alias = "repeatable_read", alias = "repeatable read")]
    RepeatableRead,
    /// Serializable: serializable snapshot isolation (`40001` on read-write and
    /// write-write cycles) when `storage.serializable_policy = "enforce"` (the
    /// default); governed by [`SerializablePolicy`] under `"warn"` or `"error"`.
    #[serde(alias = "serializable")]
    Serializable,
}

/// How a request for `SERIALIZABLE` isolation is answered (`storage.serializable_policy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SerializablePolicy {
    /// Default in 5.0: full commit-time backward validation for `SERIALIZABLE`.
    Enforce,
    /// Deprecated: run as snapshot isolation and emit a wire `WARNING` notice.
    Warn,
    /// Deprecated: refuse `BEGIN ... ISOLATION LEVEL SERIALIZABLE` with an error.
    Error,
}

impl<'de> Deserialize<'de> for SerializablePolicy {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        match raw.as_str() {
            "enforce" => Ok(SerializablePolicy::Enforce),
            "warn" => Ok(SerializablePolicy::Warn),
            "error" => Ok(SerializablePolicy::Error),
            "silent" | "accept" | "off" => Err(serde::de::Error::custom(
                "storage.serializable_policy has no silent-accept value: use \"enforce\" (the default), \
                 or deprecated \"warn\" / \"error\"",
            )),
            other => Err(serde::de::Error::custom(format!(
                "invalid storage.serializable_policy '{}': expected \"enforce\", \"warn\" or \"error\"",
                other
            ))),
        }
    }
}

/// The values of the deprecated `storage.partition_policy`, which has no
/// effect. See [`StorageConfig::partition_policy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionPolicy {
    /// The former default. No effect.
    Warn,
    /// Formerly: refuse partitioning DDL. No effect.
    Error,
}

impl<'de> Deserialize<'de> for PartitionPolicy {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        tracing::warn!(
            "storage.partition_policy is deprecated and has no effect: partitioned tables route rows, are read \
             through their partitions and enforce their bounds. Remove the setting"
        );
        match raw.as_str() {
            "warn" => Ok(PartitionPolicy::Warn),
            "error" => Ok(PartitionPolicy::Error),
            other => Err(serde::de::Error::custom(format!(
                "invalid storage.partition_policy '{}': the setting is deprecated and has no effect; remove it \
                 (\"warn\" and \"error\" are still read)",
                other
            ))),
        }
    }
}

/// Encryption configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct EncryptionConfig {
    /// Encryption enabled
    pub enabled: bool,
    /// Encryption algorithm
    pub algorithm: EncryptionAlgorithm,
    /// Key source
    pub key_source: KeySource,
    /// Key rotation interval (days)
    pub rotation_interval_days: u32,
    /// Zero-Knowledge Encryption mode (v3.5)
    #[serde(default)]
    pub zke: ZkeEncryptionConfig,
}

impl Default for EncryptionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            algorithm: EncryptionAlgorithm::Aes256Gcm,
            key_source: KeySource::Environment("HELIOSDB_ENCRYPTION_KEY".to_string()),
            rotation_interval_days: 90,
            zke: ZkeEncryptionConfig::default(),
        }
    }
}

/// Zero-Knowledge Encryption configuration (v3.5)
///
/// ZKE ensures encryption keys never leave the client. The server only
/// ever sees encrypted data and cannot decrypt without client-provided keys.
///
/// # Security Properties
///
/// - **Client-Side Encryption**: All data encrypted before transmission
/// - **Per-Request Keys**: Keys provided with each request, never stored
/// - **Key Hash Validation**: Server validates key via SHA-256 hash
/// - **Nonce-Based Replay Protection**: Each request has unique nonce
///
/// # Example Configuration
///
/// ```toml
/// [encryption.zke]
/// enabled = true
/// mode = "per_request"
/// require_key_hash = true
/// replay_protection = true
/// nonce_window_secs = 300
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZkeEncryptionConfig {
    /// Enable Zero-Knowledge Encryption mode
    pub enabled: bool,
    /// ZKE mode: "full", "hybrid", or "per_request"
    pub mode: ZkeMode,
    /// Require key hash validation on every request
    pub require_key_hash: bool,
    /// Enable nonce-based replay protection
    pub replay_protection: bool,
    /// Nonce validity window in seconds (default: 300 = 5 minutes)
    pub nonce_window_secs: u64,
    /// Maximum cached nonces for replay protection (default: 10000)
    pub max_cached_nonces: usize,
}

impl Default for ZkeEncryptionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            mode: ZkeMode::PerRequest,
            require_key_hash: true,
            replay_protection: true,
            nonce_window_secs: 300,
            max_cached_nonces: 10000,
        }
    }
}

/// Zero-Knowledge Encryption mode
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ZkeMode {
    /// Full zero-knowledge: client encrypts all data
    /// - No server-side search capabilities
    /// - Maximum privacy
    Full,
    /// Hybrid: metadata visible, row data encrypted
    /// - Table/column names unencrypted
    /// - Basic filtering possible
    Hybrid,
    /// Per-request decryption with client-provided key
    /// - Full SQL capabilities
    /// - Key zeroed after each request
    PerRequest,
}

/// Encryption algorithm
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EncryptionAlgorithm {
    /// AES-256-GCM (recommended)
    Aes256Gcm,
}

/// Encryption key source
///
/// Specifies where the encryption key is retrieved from. For security,
/// keys should never be stored in configuration files directly.
///
/// # Security Recommendations
///
/// - **Production**: Use `Kms` with a cloud provider for key management
/// - **Development**: Use `Environment` with a secure secret manager
/// - **Testing**: Use `File` with proper file permissions (chmod 600)
///
/// # Examples
///
/// ```toml
/// # Environment variable (recommended for development)
/// [encryption]
/// key_source = { Environment = "HELIOSDB_KEY" }
///
/// # AWS KMS (recommended for production)
/// [encryption]
/// key_source = { Kms = { provider = "aws", key_id = "arn:aws:kms:..." } }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeySource {
    /// Read key from environment variable
    Environment(String),
    /// Read key from file (ensure proper file permissions)
    File(PathBuf),
    /// Use cloud Key Management Service
    Kms {
        /// Cloud provider: "aws", "azure", or "gcp"
        provider: String,
        /// Key identifier (ARN for AWS, key URI for others)
        key_id: String,
    },
}

/// Server configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// Listen address
    pub listen_addr: String,
    /// PostgreSQL protocol port
    pub port: u16,
    /// Maximum connections
    pub max_connections: usize,
    /// DEPRECATED (GH#28): use `idle_session_timeout`. Honoured as
    /// `idle_session_timeout` only when that key is unset ("0") AND this value
    /// was explicitly changed from its untouched default of 300 — the default
    /// must not start closing idle sessions on upgrade. A WARN names the new
    /// key when the alias is in effect.
    #[serde(default = "default_idle_timeout_secs")]
    pub idle_timeout_secs: u64,
    /// GH#28 — PostgreSQL `authentication_timeout`: bound on the WHOLE client
    /// handshake (startup packet, TLS, password / SCRAM). A socket that never
    /// completes authentication is closed and its connection slot released.
    /// PostgreSQL GUC syntax; a bare integer is SECONDS. Default "60s";
    /// "0" disables (a Nano extension — PostgreSQL's minimum is 1s).
    /// Server-scoped: `SET authentication_timeout` is refused (55P02).
    #[serde(default = "default_authentication_timeout")]
    pub authentication_timeout: String,
    /// GH#28 — PostgreSQL `idle_session_timeout`: close an authenticated
    /// session idle outside a transaction for longer than this (FATAL 57P05).
    /// PostgreSQL GUC syntax; a bare integer is MILLISECONDS. Default "0" =
    /// disabled, as in PostgreSQL. User-settable per session via `SET`.
    #[serde(default = "default_guc_duration_off")]
    pub idle_session_timeout: String,
    /// GH#28 — PostgreSQL `idle_in_transaction_session_timeout`: close a
    /// session idle INSIDE a transaction block for longer than this (FATAL
    /// 25P03, transaction rolled back). Bare integer = milliseconds. Default
    /// "0" = disabled. Inside a transaction the SHORTER of this and
    /// `idle_session_timeout` applies. User-settable per session via `SET`.
    #[serde(default = "default_guc_duration_off")]
    pub idle_in_transaction_session_timeout: String,
    /// GH#28 — PostgreSQL `tcp_keepalives_idle`: seconds of inactivity before
    /// the kernel sends the first keepalive probe on an accepted socket. "0" =
    /// operating-system default. `SO_KEEPALIVE` itself is always enabled on
    /// the PostgreSQL, MySQL and replication listeners (as in PostgreSQL), so
    /// half-open peers are reaped by the kernel even at "0".
    #[serde(default = "default_guc_duration_off")]
    pub tcp_keepalives_idle: String,
    /// GH#28 — PostgreSQL `tcp_keepalives_interval`: seconds between keepalive
    /// probes. "0" = operating-system default.
    #[serde(default = "default_guc_duration_off")]
    pub tcp_keepalives_interval: String,
    /// GH#28 — PostgreSQL `tcp_keepalives_count`: probes sent before a
    /// connection is declared dead. 0 = operating-system default. Honoured on
    /// Linux, Android, the BSDs, macOS/iOS and Windows; ignored elsewhere.
    #[serde(default)]
    pub tcp_keepalives_count: u32,
    /// GH#28 — log a WARN (once per crossing) when in-use connections on a
    /// listener reach this percentage of `max_connections`. 0 disables; values
    /// above 100 are a configuration error.
    #[serde(default = "default_max_connections_warn_percent")]
    pub max_connections_warn_percent: u8,
    /// sprinter 263befdf85ca — how long a TEARDOWN write may block: the FATAL
    /// the server owes a client it is about to disconnect (idle-session and
    /// idle-in-transaction timeouts). SHORT and independent of the timeout that
    /// fired — bounding that write by the idle budget that just expired let a
    /// peer which stops reading hold its connection slot for another full
    /// `idle_session_timeout`. PostgreSQL GUC syntax; a bare integer is
    /// SECONDS. Default "5s". Listener-scoped: there is no `SET close_timeout`,
    /// and "0" is not "wait forever" — it falls back to a 1 s floor.
    #[serde(default = "default_close_timeout")]
    pub close_timeout: String,
    /// Maximum number of rows buffered in memory while decoding a single
    /// `COPY … FROM STDIN` stream before the server aborts the copy with a clean
    /// error and zero rows applied (0 = unlimited). Bounds peak RSS on very large
    /// streaming COPY loads: the PG-wire decoder holds typed rows, not the raw
    /// byte stream, so this caps the dominant remaining allocation.
    #[serde(default = "default_copy_max_buffered_rows")]
    pub copy_max_buffered_rows: usize,
    /// Maximum bytes accumulated for a SINGLE in-progress `COPY … FROM STDIN`
    /// record before the server aborts the copy with a clean error and zero rows
    /// applied (0 = unlimited). `copy_max_buffered_rows` only counts COMPLETED
    /// rows; this caps the partial-record state it never sees — an unterminated
    /// text line, or an unclosed quoted CSV field — so a stream with no record
    /// separator (e.g. a multi-GB single-line blob) cannot accumulate unbounded.
    #[serde(default = "default_copy_max_record_bytes")]
    pub copy_max_record_bytes: usize,
    /// TLS enabled
    pub tls_enabled: bool,
    /// TLS certificate path
    pub tls_cert_path: Option<PathBuf>,
    /// TLS key path
    pub tls_key_path: Option<PathBuf>,
    /// Offer the `X25519MLKEM768` hybrid post-quantum key-exchange group
    /// (draft-ietf-tls-ecdhe-mlkem) alongside classical groups on the
    /// PostgreSQL TLS listener. Only meaningful when `tls_enabled` is set.
    /// See `--tls-post-quantum` (the CLI flag is authoritative; this field
    /// documents the same knob for the config file).
    #[serde(default = "default_tls_post_quantum")]
    pub tls_post_quantum: bool,
    /// MySQL TLS enabled
    #[serde(default)]
    pub mysql_tls_enabled: bool,
    /// MySQL TLS certificate path
    #[serde(default)]
    pub mysql_tls_cert_path: Option<PathBuf>,
    /// MySQL TLS key path
    #[serde(default)]
    pub mysql_tls_key_path: Option<PathBuf>,
    /// Offer the `X25519MLKEM768` hybrid post-quantum key-exchange group on
    /// the MySQL TLS listener, mirroring `tls_post_quantum`. See
    /// `--mysql-tls-post-quantum` (the CLI flag is authoritative).
    #[serde(default = "default_tls_post_quantum")]
    pub mysql_tls_post_quantum: bool,
    /// The admin socket: the Unix socket the server's own operating-system
    /// user administers the running server through (`--admin-socket`).
    /// Unset: `.s.hdb.admin` inside the data directory (none for an
    /// in-memory server). A path puts it there instead; `"off"` disables it.
    #[serde(default)]
    pub admin_socket: Option<String>,
    /// Permissions of the PostgreSQL Unix socket (`--pg-socket-dir`), octal.
    /// Default `"0770"`: the server's user and group. `"0777"` lets every
    /// local user connect (authentication still applies).
    #[serde(default = "default_socket_mode")]
    pub pg_socket_mode: String,
    /// Permissions of the MySQL Unix socket (`--mysql-socket`), octal.
    /// Default `"0770"`. That socket has no login, so this mode is what
    /// decides who may use it.
    #[serde(default = "default_socket_mode")]
    pub mysql_socket_mode: String,
}

fn default_socket_mode() -> String {
    format!("{:04o}", crate::admin::socket::DEFAULT_SOCKET_MODE)
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_addr: "127.0.0.1".to_string(),
            port: 5432,
            max_connections: 100,
            idle_timeout_secs: default_idle_timeout_secs(),
            authentication_timeout: default_authentication_timeout(),
            idle_session_timeout: default_guc_duration_off(),
            idle_in_transaction_session_timeout: default_guc_duration_off(),
            tcp_keepalives_idle: default_guc_duration_off(),
            tcp_keepalives_interval: default_guc_duration_off(),
            tcp_keepalives_count: 0,
            max_connections_warn_percent: default_max_connections_warn_percent(),
            close_timeout: default_close_timeout(),
            copy_max_buffered_rows: default_copy_max_buffered_rows(),
            copy_max_record_bytes: default_copy_max_record_bytes(),
            tls_enabled: false,
            tls_cert_path: None,
            tls_key_path: None,
            tls_post_quantum: default_tls_post_quantum(),
            mysql_tls_enabled: false,
            mysql_tls_cert_path: None,
            mysql_tls_key_path: None,
            mysql_tls_post_quantum: default_tls_post_quantum(),
            admin_socket: None,
            pg_socket_mode: default_socket_mode(),
            mysql_socket_mode: default_socket_mode(),
        }
    }
}

impl ServerConfig {
    /// The permissions `[server] pg_socket_mode` asks for.
    pub fn pg_socket_mode_bits(&self) -> crate::Result<u32> {
        Self::socket_mode_bits("pg_socket_mode", &self.pg_socket_mode)
    }

    /// The permissions `[server] mysql_socket_mode` asks for.
    pub fn mysql_socket_mode_bits(&self) -> crate::Result<u32> {
        Self::socket_mode_bits("mysql_socket_mode", &self.mysql_socket_mode)
    }

    fn socket_mode_bits(key: &str, raw: &str) -> crate::Result<u32> {
        crate::admin::socket::parse_socket_mode(raw)
            .map_err(|why| crate::Error::config(format!("invalid value for [server] {key} = \"{raw}\": {why}")))
    }

    /// GH#28: validate the connection-lifetime keys. Every duration must be
    /// PostgreSQL GUC syntax and `max_connections_warn_percent` must be
    /// 0..=100. Called from [`Config::validate`] and explicitly by
    /// `heliosdb-nano start` after the CLI overrides are merged.
    pub fn validate_connection_policy(&self) -> crate::Result<()> {
        use crate::protocol::postgres::timeouts::parse_guc_duration_ms;
        for (key, raw, bare_unit_ms) in [
            ("authentication_timeout", &self.authentication_timeout, 1_000u64),
            ("idle_session_timeout", &self.idle_session_timeout, 1),
            (
                "idle_in_transaction_session_timeout",
                &self.idle_in_transaction_session_timeout,
                1,
            ),
            ("tcp_keepalives_idle", &self.tcp_keepalives_idle, 1_000),
            ("tcp_keepalives_interval", &self.tcp_keepalives_interval, 1_000),
            ("close_timeout", &self.close_timeout, 1_000),
        ] {
            if parse_guc_duration_ms(raw, bare_unit_ms).is_err() {
                return Err(crate::Error::config(format!(
                    "invalid value for [server] {key} = \"{raw}\": expected a PostgreSQL duration \
                     (integer, or integer followed by us|ms|s|min|h|d; 0 disables)"
                )));
            }
        }
        if self.max_connections_warn_percent > 100 {
            return Err(crate::Error::config(format!(
                "[server] max_connections_warn_percent = {} is out of range (0 disables, max 100)",
                self.max_connections_warn_percent
            )));
        }
        self.pg_socket_mode_bits()?;
        self.mysql_socket_mode_bits()?;
        Ok(())
    }
}

/// Performance configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PerformanceConfig {
    /// Worker threads
    pub worker_threads: usize,
    /// Default statement timeout in seconds, used when neither the session
    /// nor `storage.statement_timeout_ms` sets one. Unset means unlimited.
    pub query_timeout_secs: Option<u64>,
    /// Enable SIMD
    pub simd_enabled: bool,
    /// Parallel query execution
    pub parallel_query: bool,
    /// Read-hot-path lock-contention census (W3.1). Samples the plan/parse/
    /// result cache shard mutexes and the ART index registry via
    /// try-lock-first accounting and surfaces the `heliosdb_lock_census`
    /// system view. Requires the `lock-census` build feature — ignored, and
    /// zero-cost, otherwise. Off by default: diagnostic only.
    pub lock_census: bool,
    /// Per-statement-class write-volume census (W3.2). Counts durable bytes
    /// written to `data:` vs the `v:`/`v_idx:` version chain vs secondary-index
    /// keys, split by statement class, and surfaces the `heliosdb_write_volume`
    /// system view. Runtime-only (no build feature); zero-cost when off — one
    /// relaxed atomic load per write funnel. Off by default: diagnostic only.
    pub write_volume_stats: bool,
    /// COPY fast-path phase-timing census (W3.4). Splits the COPY bulk-insert
    /// funnel's wall time across its phases (wire decode, type conversion,
    /// constraint checks, WriteBatch build, durable commit, ART maintenance) and
    /// surfaces the `heliosdb_copy_phase_stats` system view, to measure the ART-
    /// maintenance share of a COPY. Runtime-only (no build feature); zero-cost
    /// when off — one relaxed atomic load per phase boundary. Off by default:
    /// diagnostic only.
    pub copy_phase_stats: bool,
    /// Rows staged per chunk when `INSERT … SELECT` runs INSIDE a transaction
    /// (#100). Validated rows are collected in chunks of this size and handed
    /// to the transactional multi-row insert path, so `ROLLBACK` removes them
    /// and a failure on row N removes rows 1..N-1. Bounds the transient
    /// per-chunk buffer; the transaction's write set still holds every row
    /// until COMMIT, exactly as for a multi-row `INSERT … VALUES`.
    /// `0` = a single chunk. Default 1000.
    #[serde(default = "default_insert_select_txn_batch_rows")]
    pub insert_select_txn_batch_rows: usize,
    /// Memory ONE join may materialize before the query is refused, in
    /// megabytes (GH#29 c7, M3). Covers exactly two materializations: the hash
    /// join's build side, and the right input of every nested-loop join — a
    /// RIGHT / FULL join whose ON carries a residual term, a LATERAL join, a
    /// theta join (`ON a.x > b.y`) and any ON clause no key term binds. Both
    /// had no cap at all; a query over a right input larger than this limit
    /// that used to complete (slowly) is now refused, with a message naming
    /// this key (GH#29 c8, m3).
    ///
    /// NOT covered, and stated so this is not read as a whole-engine memory
    /// bound (GH#29 c9, m5): the INDEX nested loop buffers its whole join
    /// RESULT with no cap and no accounting, so an index-eligible join with a
    /// large output can still grow unbounded whatever this key says.
    ///
    /// PER DATABASE (sprinter `f469f178aa29`): every join is capped by the
    /// configuration of the engine it runs against, so two `EmbeddedDatabase`
    /// handles open in one process do not re-cap each other. It used to be a
    /// process-global with last-config-wins semantics, which meant opening a
    /// second database silently changed the first's cap.
    /// `--join-memory-limit-mb` wins over this; the
    /// `HELIOSDB_HASH_JOIN_MEM_MB` environment variable wins over both.
    /// `0` = use the built-in default. Default 1024 (1 GB).
    #[serde(default = "default_join_memory_limit_mb")]
    pub join_memory_limit_mb: usize,
    /// Maximum total bytes held by the PostgreSQL wire query result cache (`0` disables caching).
    #[serde(default = "default_result_cache_max_bytes")]
    pub result_cache_max_bytes: usize,
    /// Maximum approximate bytes of a single cached query result entry (`0` disables caching).
    #[serde(default = "default_result_cache_max_entry_bytes")]
    pub result_cache_max_entry_bytes: usize,
    /// True when `result_cache_max_bytes` was explicitly set in TOML.
    #[serde(skip)]
    pub result_cache_explicit: bool,
}

fn default_insert_select_txn_batch_rows() -> usize {
    1000
}

fn default_join_memory_limit_mb() -> usize {
    1024
}

fn default_result_cache_max_bytes() -> usize {
    16 * 1024 * 1024
}

fn default_result_cache_max_entry_bytes() -> usize {
    1024 * 1024
}

impl Default for PerformanceConfig {
    fn default() -> Self {
        Self {
            worker_threads: num_cpus::get(),
            query_timeout_secs: None,
            simd_enabled: true,
            parallel_query: true,
            lock_census: false,
            write_volume_stats: false,
            copy_phase_stats: false,
            insert_select_txn_batch_rows: default_insert_select_txn_batch_rows(),
            join_memory_limit_mb: default_join_memory_limit_mb(),
            result_cache_max_bytes: default_result_cache_max_bytes(),
            result_cache_max_entry_bytes: default_result_cache_max_entry_bytes(),
            result_cache_explicit: false,
        }
    }
}

// Add num_cpus to dependencies
// For now use a simple fallback
mod num_cpus {
    pub fn get() -> usize {
        std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4)
    }
}

/// Optimizer configuration (v2.1)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct OptimizerConfig {
    /// Enable query optimizer
    pub enabled: bool,
    /// Enable sequential scan
    pub enable_seqscan: bool,
    /// Enable index scan
    pub enable_indexscan: bool,
    /// Enable hash join
    pub enable_hashjoin: bool,
    /// Enable merge join
    pub enable_mergejoin: bool,
    /// Enable nested loop join
    pub enable_nestloop: bool,
    /// Cost model parameters
    pub seq_page_cost: f64,
    pub random_page_cost: f64,
    pub cpu_tuple_cost: f64,
    pub cpu_index_tuple_cost: f64,
}

impl Default for OptimizerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            enable_seqscan: true,
            enable_indexscan: true,
            enable_hashjoin: true,
            enable_mergejoin: true,
            enable_nestloop: true,
            seq_page_cost: 1.0,
            random_page_cost: 4.0,
            cpu_tuple_cost: 0.01,
            cpu_index_tuple_cost: 0.005,
        }
    }
}

/// Authentication configuration (v2.1)
///
/// `Debug` is written by hand below: `jwt_secret` must not appear in a debug
/// print (`config check` prints the configuration through it).
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthenticationConfig {
    /// Enable authentication
    pub enabled: bool,
    /// Authentication method
    pub method: AuthMethod,
    /// JWT secret key (for JWT auth)
    pub jwt_secret: Option<String>,
    /// JWT expiration time (seconds)
    pub jwt_expiration_secs: u64,
    /// Password hash algorithm
    pub password_hash_algorithm: PasswordHashAlgorithm,
    /// Users file path (for file-based auth)
    pub users_file: Option<PathBuf>,
    /// Compatibility escape for the pre-4.20 `GRANT`/`REVOKE` behaviour.
    ///
    /// This flag only decides how *strict* `GRANT`/`REVOKE` are about names.
    /// It does not change what a stored grant allows: privileges are enforced
    /// either way.
    ///
    /// * `false` (default): `GRANT`/`REVOKE` naming a role or object that does
    ///   not exist raise an error.
    /// * `true`: unknown grantees/objects are skipped and the statement
    ///   succeeds (grants whose grantee AND object exist are still stored).
    ///
    /// `SET ROLE` is not affected by it any more: it switches the session's
    /// role, or is refused, in both settings.
    ///
    /// Set it to `true` only to unblock a pre-existing script or restore that
    /// depended on the old always-succeed behaviour.
    pub legacy_acl_noop: bool,
}

impl Default for AuthenticationConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            method: AuthMethod::Trust,
            jwt_secret: None,
            jwt_expiration_secs: 86400, // 24 hours
            password_hash_algorithm: PasswordHashAlgorithm::Argon2,
            users_file: None,
            // Strict by default: a GRANT that names a nonexistent role is a
            // bug in the caller, and a silently-acked SET ROLE is a false
            // security claim. Opt back in only for compatibility.
            legacy_acl_noop: false,
        }
    }
}

/// Authentication method
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthMethod {
    /// No authentication (dev mode)
    Trust,
    /// Password authentication
    Password,
    /// JWT authentication
    Jwt,
    /// LDAP authentication
    Ldap,
}

/// Password hash algorithm
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PasswordHashAlgorithm {
    /// Argon2 (recommended)
    Argon2,
    /// BCrypt
    Bcrypt,
    /// PBKDF2
    Pbkdf2,
}

/// Compression configuration (v2.1)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CompressionConfig {
    /// Default compression type
    pub default_type: CompressionType,
    /// Compression level (1-22 for zstd)
    pub level: i32,
    /// Enable ALP compression for numeric columns
    pub enable_alp: bool,
    /// Enable FSST compression for string columns
    pub enable_fsst: bool,
    /// Minimum data size to trigger compression (bytes)
    pub min_size_bytes: usize,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            default_type: CompressionType::Zstd,
            level: 3,
            enable_alp: true,
            enable_fsst: true,
            min_size_bytes: 1024, // 1KB
        }
    }
}

/// Materialized view configuration (v2.3 - Incremental MVs)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MaterializedViewConfig {
    /// Enable auto-refresh by default
    pub auto_refresh_default: bool,
    /// Default max CPU percentage for refresh
    pub default_max_cpu_percent: u8,
    /// Refresh check interval (seconds)
    pub refresh_check_interval_secs: u64,
    /// Maximum concurrent refreshes
    pub max_concurrent_refreshes: usize,
    /// Enable incremental refresh feature (v2.3.0)
    pub enable_incremental: bool,
    /// Enable delta tracking for base tables (v2.3.0)
    pub enable_delta_tracking: bool,
    /// Enable CPU-aware scheduling (v2.3.0)
    pub enable_scheduler: bool,
    /// Delta retention period in hours (purge old deltas)
    pub delta_retention_hours: u64,
}

impl Default for MaterializedViewConfig {
    fn default() -> Self {
        Self {
            auto_refresh_default: false,
            default_max_cpu_percent: 15,
            refresh_check_interval_secs: 60,
            max_concurrent_refreshes: 2,
            enable_incremental: false,   // Disabled by default, opt-in
            enable_delta_tracking: true, // Active automatically once materialized views exist
            enable_scheduler: false,     // Disabled by default
            delta_retention_hours: 168,  // 7 days
        }
    }
}

/// Vector index configuration (v2.1)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct VectorConfig {
    /// Default vector index type
    pub default_index_type: VectorIndexType,
    /// HNSW ef_construction parameter
    pub hnsw_ef_construction: usize,
    /// HNSW M parameter (connections per layer)
    pub hnsw_m: usize,
    /// Enable product quantization
    pub enable_pq: bool,
    /// PQ subvector count
    pub pq_subvectors: usize,
    /// PQ bits per subvector
    pub pq_bits: usize,
}

impl VectorConfig {
    /// Sprinter 746342a0bfbb: the HNSW construction defaults must be values the
    /// index can be built and dumped with (hnsw_rs exits the process for an M
    /// above 256 and dumps M as a `u8`).
    pub fn validate(&self) -> crate::Result<()> {
        use crate::vector::hnsw_index::{MAX_MAX_CONNECTIONS, MIN_MAX_CONNECTIONS};
        if !(MIN_MAX_CONNECTIONS..=MAX_MAX_CONNECTIONS).contains(&self.hnsw_m) {
            return Err(crate::Error::config(format!(
                "vector.hnsw_m must be between {MIN_MAX_CONNECTIONS} and {MAX_MAX_CONNECTIONS}, got {}",
                self.hnsw_m
            )));
        }
        if self.hnsw_ef_construction < 1 {
            return Err(crate::Error::config("vector.hnsw_ef_construction must be at least 1"));
        }
        Ok(())
    }
}

impl Default for VectorConfig {
    fn default() -> Self {
        Self {
            default_index_type: VectorIndexType::Hnsw,
            hnsw_ef_construction: 200,
            hnsw_m: 16,
            enable_pq: true,
            pq_subvectors: 8,
            pq_bits: 8,
        }
    }
}

/// Vector index type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VectorIndexType {
    /// Flat (brute force, exact)
    Flat,
    /// HNSW (approximate, fast)
    Hnsw,
    /// IVF (inverted file)
    Ivf,
}

/// Session configuration (v3.1.0)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionConfig {
    /// Session timeout in seconds (default: 3600 = 1 hour)
    pub timeout_secs: u64,
    /// Maximum sessions per user (default: 10)
    pub max_sessions_per_user: u32,
    /// Session cleanup interval in seconds (default: 300 = 5 minutes)
    pub cleanup_interval_secs: u64,
    /// Maximum nested user-defined-function invocations on one thread
    /// (default: 32).
    ///
    /// A UDF body re-enters the parser/planner/executor, so a self-recursive
    /// function would otherwise recurse until the thread's stack is exhausted —
    /// an abort, not an error. When the limit is reached the call fails loudly
    /// with a message naming this setting. Raise it if a legitimately deep
    /// nesting of functions is needed; lower it to fail faster on runaway
    /// recursion. Must be at least 1 (0 would make every UDF call fail).
    pub udf_max_call_depth: u32,
    /// How long a statement waits for a table's writer lock, in milliseconds
    /// (default: 30000), before it fails with SQLSTATE 55P03 naming what holds it.
    ///
    /// A statement or transaction that writes a table holds it shared; a schema
    /// statement, `TRUNCATE` or `MERGE BRANCH` holds it exclusively. So during a long
    /// `ALTER TABLE` writers wait, and an `ALTER TABLE` waits for the writers already
    /// there, including a transaction left open. Readers never wait. Must be at least
    /// 1. This is a server setting; `[locks] timeout_ms` is the row-level wait.
    pub lock_timeout_ms: u64,
    /// The most rows one SQL cursor may hold (default: 100000; 0 = no limit).
    ///
    /// `DECLARE … CURSOR` runs its query once and keeps the result until the
    /// cursor is closed, so the result is bounded: a query that returns more
    /// rows fails at `DECLARE` with SQLSTATE 54000 naming this setting.
    pub cursor_max_rows: usize,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            timeout_secs: 3600,
            max_sessions_per_user: 10,
            cleanup_interval_secs: 300,
            udf_max_call_depth: 32,
            lock_timeout_ms: 30_000,
            cursor_max_rows: 100_000,
        }
    }
}

impl SessionConfig {
    /// Validate configuration values
    pub fn validate(&self) -> crate::Result<()> {
        if self.timeout_secs < 1 {
            return Err(crate::Error::config("session.timeout_secs must be at least 1 second"));
        }
        if self.max_sessions_per_user < 1 {
            return Err(crate::Error::config("session.max_sessions_per_user must be at least 1"));
        }
        if self.cleanup_interval_secs < 1 {
            return Err(crate::Error::config(
                "session.cleanup_interval_secs must be at least 1 second",
            ));
        }
        if self.udf_max_call_depth < 1 {
            return Err(crate::Error::config(
                "session.udf_max_call_depth must be at least 1 (0 would refuse every function call)",
            ));
        }
        self.validate_lock_timeout()
    }

    /// `lock_timeout_ms`, on its own: `Config::from_toml_str` asks this at load, since a
    /// server started with `--config` does not run [`Self::validate`].
    pub fn validate_lock_timeout(&self) -> crate::Result<()> {
        if self.lock_timeout_ms < 1 {
            return Err(crate::Error::config(
                "session.lock_timeout_ms must be at least 1 millisecond",
            ));
        }
        Ok(())
    }
}

/// PL/pgSQL routine execution limits (`[procedural]`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ProceduralConfig {
    /// The most iterations one LOOP, WHILE or FOR of a PL/pgSQL routine may
    /// run before the call fails with an error naming this setting
    /// (default: 0 = unlimited, as in PostgreSQL). Every iteration also checks
    /// the statement timeout, so a runaway loop under a timeout is cancelled.
    pub max_loop_iterations: u64,
}

/// Lock configuration (v3.1.0)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LockConfig {
    /// Pessimistic row-lock acquisition timeout in milliseconds (default: 1000).
    ///
    /// A same-row write-write waiter can never be granted the lock while the
    /// holder stays open, so this bounds a *futile* spin (see the futility note
    /// on `storage::LockManager::with_default_timeout`): a short bound turns a
    /// server-wide stall into a fast, retriable serialization failure (40001).
    /// The env override `NANO_LOCK_TIMEOUT_MS` takes precedence over this value
    /// for backward compatibility (env > config > built-in default).
    pub timeout_ms: u32,
    /// Deadlock detection interval in milliseconds (default: 100)
    pub deadlock_check_interval_ms: u32,
    /// Maximum number of concurrent lock holders (default: 10000)
    pub max_lock_holders: u32,
    /// W3.3: maximum automatic retries for an AUTOCOMMIT statement that hits a
    /// same-row write conflict (serialization failure, SQLSTATE 40001) against
    /// a fresh snapshot. `0` = OFF (surface 40001 immediately). Explicit
    /// transactions never auto-retry regardless of this setting — the client
    /// owns their retry (PostgreSQL contract). Default: 3.
    pub statement_retry_max: u32,
    /// W3.3: base backoff between statement retries in milliseconds; grows
    /// exponentially with full jitter up to `statement_retry_backoff_max_ms`
    /// (anti-livelock). Default: 5.
    pub statement_retry_backoff_ms: u64,
    /// W3.3: cap on the backoff sleep per statement retry (milliseconds).
    /// Default: 100.
    pub statement_retry_backoff_max_ms: u64,
    /// Maximum number of DISTINCT advisory-lock keys one session may hold at
    /// once (`pg_advisory_lock` family). `0` = unlimited.
    ///
    /// The advisory-lock table is process-global and grows only when a client
    /// asks it to, so an unbounded table is a client-controlled memory sink —
    /// PostgreSQL bounds the equivalent with `max_locks_per_transaction`
    /// against a fixed shared-memory pool. Exceeding the cap REFUSES the new
    /// lock (fails closed) rather than evicting someone else's. Re-acquiring a
    /// key the session already holds is never refused. Default: 1024.
    pub max_advisory_locks_per_session: u32,
}

impl Default for LockConfig {
    fn default() -> Self {
        Self {
            // 1000 ms is the effective production default the futility note
            // established (previously only reachable via NANO_LOCK_TIMEOUT_MS;
            // W3.3 wires this config value to the LockManager too).
            timeout_ms: 1000,
            deadlock_check_interval_ms: 100,
            max_lock_holders: 10000,
            statement_retry_max: 3,
            statement_retry_backoff_ms: 5,
            statement_retry_backoff_max_ms: 100,
            max_advisory_locks_per_session: 1024,
        }
    }
}

impl LockConfig {
    /// Validate configuration values
    pub fn validate(&self) -> crate::Result<()> {
        if self.timeout_ms < 100 {
            return Err(crate::Error::config(
                "locks.timeout_ms must be at least 100 milliseconds",
            ));
        }
        if self.deadlock_check_interval_ms < 10 {
            return Err(crate::Error::config(
                "locks.deadlock_check_interval_ms must be at least 10 milliseconds",
            ));
        }
        if self.max_lock_holders < 1 {
            return Err(crate::Error::config("locks.max_lock_holders must be at least 1"));
        }
        // The backoff cap must not sit below the base, or the full-jitter
        // exponential backoff would have an empty range to draw from.
        if self.statement_retry_backoff_max_ms < self.statement_retry_backoff_ms {
            return Err(crate::Error::config(
                "locks.statement_retry_backoff_max_ms must be >= locks.statement_retry_backoff_ms",
            ));
        }
        Ok(())
    }
}

/// Dump configuration (v3.1.0)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DumpConfig {
    /// Enable automatic dumps on a schedule (default: false)
    #[serde(default)]
    pub auto_dump_enabled: bool,
    /// Cron-style schedule for automatic dumps (e.g., "0 */6 * * *")
    #[serde(default)]
    pub schedule: String,
    /// Compression algorithm: "zstd", "gzip", "none" (default: "zstd")
    #[serde(default = "default_dump_compression")]
    pub compression: String,
    /// Maximum size of a single dump file in MB before refusing / rolling (default: 10000)
    #[serde(default = "default_max_dump_size_mb")]
    pub max_dump_size_mb: u64,
    /// Number of old dumps to keep (`keep_last`; 0 = keep all, default: 10)
    #[serde(default = "default_keep_dumps", alias = "keep_last")]
    pub keep_dumps: usize,
    /// Age retention in days for scheduled backups (`0` = keep regardless of age)
    #[serde(default)]
    pub keep_days: u64,
    /// Confined server directory to store online backups and scheduled dumps (default: ".dumps")
    #[serde(default = "default_dump_dir", alias = "directory")]
    pub dump_dir: String,
}

fn default_dump_compression() -> String {
    "zstd".to_string()
}

fn default_max_dump_size_mb() -> u64 {
    10000
}

fn default_keep_dumps() -> usize {
    10
}

fn default_dump_dir() -> String {
    ".dumps".to_string()
}

impl Default for DumpConfig {
    fn default() -> Self {
        Self {
            auto_dump_enabled: false,
            schedule: String::new(),
            compression: default_dump_compression(),
            max_dump_size_mb: default_max_dump_size_mb(),
            keep_dumps: default_keep_dumps(),
            keep_days: 0,
            dump_dir: default_dump_dir(),
        }
    }
}

impl DumpConfig {
    /// Validate configuration values
    pub fn validate(&self) -> crate::Result<()> {
        // Validate compression type
        match self.compression.as_str() {
            "zstd" | "gzip" | "none" => {}
            _ => {
                return Err(crate::Error::config(format!(
                    "dump.compression must be 'zstd', 'gzip', or 'none', got '{}'",
                    self.compression
                )));
            }
        }

        // Validate max dump size
        if self.max_dump_size_mb < 1 {
            return Err(crate::Error::config("dump.max_dump_size_mb must be at least 1 MB"));
        }

        // Validate cron schedule if auto_dump_enabled
        if self.auto_dump_enabled && !self.schedule.is_empty() {
            Self::validate_cron_schedule(&self.schedule)?;
        }

        Ok(())
    }

    /// Validate cron schedule format (basic validation)
    fn validate_cron_schedule(schedule: &str) -> crate::Result<()> {
        let parts: Vec<&str> = schedule.split_whitespace().collect();
        if parts.len() != 5 {
            return Err(crate::Error::config(format!(
                "Invalid cron schedule format '{}'. Expected 5 fields: minute hour day month weekday",
                schedule
            )));
        }
        Ok(())
    }
}

/// Resource quota configuration (v3.1.0)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ResourceQuotaConfig {
    /// Memory limit per user in MB (default: 1024)
    pub memory_limit_per_user_mb: u64,
    /// Maximum concurrent queries per user (default: 100)
    pub max_concurrent_queries: u32,
    /// Query execution timeout in seconds (default: 300 = 5 minutes)
    pub query_timeout_secs: u64,
    /// Length of the per-tenant QPS window in milliseconds (default: 1000).
    ///
    /// F3 (sprinter c837352dabef): a tenant's `max_qps` is the budget for ONE
    /// window, and this is how long that window lasts. It used to be implicit —
    /// `TenantManager::reset_qps_window` had to be driven by a caller at the
    /// intended cadence, and no caller existed anywhere in the tree, so
    /// `queries_this_window` only ever climbed and `max_qps` behaved as a
    /// LIFETIME quota: a tenant got `max_qps` statements for the life of the
    /// process and was refused forever after. The window is now evaluated
    /// lazily against this length on every quota check, so it holds on the
    /// embedded/library path too (no tokio runtime, no background task).
    pub tenant_qps_window_ms: u64,
}

impl Default for ResourceQuotaConfig {
    fn default() -> Self {
        Self {
            memory_limit_per_user_mb: 1024,
            max_concurrent_queries: 100,
            query_timeout_secs: 300,
            // 1 second: the cadence `start_qps_reset_task` always used, so a
            // deployment that relied on that task sees identical behavior.
            tenant_qps_window_ms: 1000,
        }
    }
}

impl ResourceQuotaConfig {
    /// Validate configuration values
    pub fn validate(&self) -> crate::Result<()> {
        if self.memory_limit_per_user_mb < 1 {
            return Err(crate::Error::config(
                "resource_quotas.memory_limit_per_user_mb must be at least 1 MB",
            ));
        }
        if self.max_concurrent_queries < 1 {
            return Err(crate::Error::config(
                "resource_quotas.max_concurrent_queries must be at least 1",
            ));
        }
        if self.query_timeout_secs < 1 {
            return Err(crate::Error::config(
                "resource_quotas.query_timeout_secs must be at least 1 second",
            ));
        }
        // F3: a zero-length window would roll on every single check, which
        // makes `max_qps` unenforceable (every query starts a fresh budget).
        if self.tenant_qps_window_ms < 1 {
            return Err(crate::Error::config(
                "resource_quotas.tenant_qps_window_ms must be at least 1 millisecond",
            ));
        }
        Ok(())
    }
}

/// BaaS REST API configuration (v3.2.0)
///
/// Controls the PostgREST-compatible REST API layer that exposes tables
/// as RESTful endpoints at `/rest/v1/`.
///
/// # Example (TOML)
///
/// ```toml
/// [api]
/// jwt_secret = "super-secret-key"
/// anon_key = "eyJhbGciOi..."
/// service_role_key = "eyJhbGciOi..."
/// ```
///
/// # Why `Debug` is hand-written
///
/// Every field below except `jwt_secret_is_ephemeral` and `oauth_providers` is a
/// CREDENTIAL. A derived `Debug` would print all of them, and a single `{:?}` in a
/// future log line — `tracing::debug!("api config: {config:?}")` is the obvious way to
/// write it — would put the token-signing key and the service-role key, which bypasses
/// RLS, into the log file. The impl below renders each secret as `<redacted>` while
/// keeping `None` distinguishable from a redacted `Some`, so the output is still worth
/// printing. `Serialize`/`Deserialize` are untouched: config round-tripping must keep
/// working, and that path writes to a file the operator already controls.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ApiConfig {
    /// JWT secret used to sign and verify authentication tokens.
    ///
    /// If not set, a random 256-bit hex string is generated at startup and
    /// [`ApiConfig::jwt_secret_is_ephemeral`] is true.
    pub jwt_secret: String,
    /// True when `jwt_secret` was GENERATED rather than configured.
    ///
    /// Not deserialized from the file — it is derived in
    /// [`Config::from_toml_str`] by asking the raw TOML document whether
    /// `[api] jwt_secret` was actually present, because after deserialization a
    /// generated value is indistinguishable from a configured one.
    ///
    /// The server warns when this is true: an ephemeral key means every token it
    /// issues stops verifying at restart. The alternative — a constant fallback
    /// secret — is not on the table, because a published signing key lets anyone
    /// mint a valid session (the same shape as the `--auth md5` fail-open fixed
    /// in v4.26.0).
    #[serde(skip)]
    pub jwt_secret_is_ephemeral: bool,
    /// Anonymous API key that grants unauthenticated read access.
    pub anon_key: Option<String>,
    /// Service-role API key that grants full admin access (bypasses RLS).
    pub service_role_key: Option<String>,
    /// Run a request that carries the token of an app user as the database role
    /// the token names, on every HTTP endpoint: its grants apply (its row-level
    /// security policies do without this setting too), a role that does not exist or that is a
    /// superuser is refused. Off by default. See `docs/guides/baas.md`.
    pub enforce_token_roles: bool,
    /// OAuth2 provider configurations (Google, GitHub, etc.).
    ///
    /// # Example (TOML)
    ///
    /// ```toml
    /// [[api.oauth_providers]]
    /// name = "google"
    /// client_id = "123456.apps.googleusercontent.com"
    /// client_secret = "GOCSPX-..."
    /// redirect_uri = "http://localhost:8080/auth/v1/callback"
    ///
    /// [[api.oauth_providers]]
    /// name = "github"
    /// client_id = "Iv1.abc123"
    /// client_secret = "deadbeef..."
    /// redirect_uri = "http://localhost:8080/auth/v1/callback"
    /// ```
    #[serde(default)]
    pub oauth_providers: Vec<OAuthProviderConfig>,
    /// HTTP credential-limiter: failed credential attempts tolerated per peer
    /// before its requests are answered 429. Zero is rejected at startup.
    pub http_auth_max_failures: u32,
    /// HTTP credential-limiter: window, in seconds, over which per-peer failures
    /// are counted and the `Retry-After` value advertised. Zero is rejected.
    pub http_auth_failure_window_secs: u64,
    /// HTTP credential-limiter: hard cap on the number of distinct peers tracked
    /// at once. Zero is rejected.
    pub http_auth_max_tracked_peers: usize,
    /// HTTP credential-limiter: hard cap on simultaneous credential verifications
    /// across all peers. Bounds CPU an unauthenticated peer can occupy. Zero is
    /// rejected.
    pub http_auth_max_in_flight: usize,
}

/// Configuration for a single OAuth2 provider.
///
/// `Debug` is hand-written for the same reason as [`ApiConfig`]: `client_secret` is a
/// credential, and this struct is reachable from a `{:?}` of the whole [`Config`].
#[derive(Clone, Serialize, Deserialize)]
pub struct OAuthProviderConfig {
    /// Provider name: `"google"` or `"github"`.
    pub name: String,
    /// OAuth2 Client ID issued by the provider.
    pub client_id: String,
    /// OAuth2 Client Secret issued by the provider.
    pub client_secret: String,
    /// The absolute URL the provider should redirect back to after authorization.
    pub redirect_uri: String,
}

/// What a redacted secret renders as in `Debug` output.
///
/// A fixed marker rather than a length or a prefix: both of those are information about
/// the key, and neither helps anyone reading a log.
const REDACTED: &str = "<redacted>";

/// Render an optional secret for `Debug`.
///
/// Deliberately returns `Option<&str>` rather than a `String`, so `None` prints as
/// `None` and a configured value prints as `Some("<redacted>")`. "Is this key set at
/// all?" is the question a debug dump is usually being read to answer, and collapsing
/// both cases to one string would throw that answer away.
fn redacted_opt(value: &Option<String>) -> Option<&'static str> {
    value.as_ref().map(|_| REDACTED)
}

impl std::fmt::Debug for AuthenticationConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthenticationConfig")
            .field("enabled", &self.enabled)
            .field("method", &self.method)
            .field("jwt_secret", &redacted_opt(&self.jwt_secret))
            .field("jwt_expiration_secs", &self.jwt_expiration_secs)
            .field("password_hash_algorithm", &self.password_hash_algorithm)
            .field("users_file", &self.users_file)
            .field("legacy_acl_noop", &self.legacy_acl_noop)
            .finish()
    }
}

impl std::fmt::Debug for ApiConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiConfig")
            .field("jwt_secret", &REDACTED)
            .field("jwt_secret_is_ephemeral", &self.jwt_secret_is_ephemeral)
            .field("anon_key", &redacted_opt(&self.anon_key))
            .field("service_role_key", &redacted_opt(&self.service_role_key))
            .field("enforce_token_roles", &self.enforce_token_roles)
            // `OAuthProviderConfig` redacts its own secret, so nesting is safe.
            .field("oauth_providers", &self.oauth_providers)
            .field("http_auth_max_failures", &self.http_auth_max_failures)
            .field("http_auth_failure_window_secs", &self.http_auth_failure_window_secs)
            .field("http_auth_max_tracked_peers", &self.http_auth_max_tracked_peers)
            .field("http_auth_max_in_flight", &self.http_auth_max_in_flight)
            .finish()
    }
}

impl std::fmt::Debug for OAuthProviderConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuthProviderConfig")
            .field("name", &self.name)
            // Not a secret: it travels to the provider in the authorize redirect, in
            // plain sight of the user's browser.
            .field("client_id", &self.client_id)
            .field("client_secret", &REDACTED)
            .field("redirect_uri", &self.redirect_uri)
            .finish()
    }
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            jwt_secret: generate_random_secret(),
            // Default() means nobody configured one.
            jwt_secret_is_ephemeral: true,
            anon_key: None,
            service_role_key: None,
            enforce_token_roles: false,
            oauth_providers: Vec::new(),
            http_auth_max_failures: crate::api::http_auth::MAX_FAILURES,
            http_auth_failure_window_secs: crate::api::http_auth::FAILURE_WINDOW.as_secs(),
            http_auth_max_tracked_peers: crate::api::http_auth::MAX_TRACKED_PEERS,
            http_auth_max_in_flight: crate::api::http_auth::MAX_IN_FLIGHT_VERIFICATIONS,
        }
    }
}

/// Generate a random 64-character hex string (256 bits) for use as a JWT secret.
///
/// This value SIGNS AUTHENTICATION TOKENS once the HTTP API is mounted, so it is
/// generated from the OS entropy source via `rand::thread_rng` (a CSPRNG).
///
/// The previous implementation derived it from two `RandomState` hashers and then
/// wrote them out TWICE — `{h1}{h2}{h1}{h2}`. That is 128 bits of entropy formatted
/// to look like 256, from a source seeded for HashDoS resistance rather than for
/// key generation. It signed nothing at the time, because the API router was never
/// mounted; it does now, so it has to be a real key.
pub fn generate_jwt_secret() -> String {
    generate_random_secret()
}

fn generate_random_secret() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    bytes.iter().fold(String::with_capacity(64), |mut acc, b| {
        use std::fmt::Write;
        let _ = write!(acc, "{b:02x}");
        acc
    })
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
mod tests {
    use super::*;

    // ------------------------------------------------------------------
    // v03.4: unknown keys, keys with no effect, strict mode
    // ------------------------------------------------------------------

    #[test]
    fn an_unknown_key_in_a_known_section_is_reported_and_strict_refuses_it() {
        let (config, warnings) = Config::load_report("[authentication]\npasswrod = \"x\"\n").unwrap();
        assert!(!config.strict_config);
        assert_eq!(warnings.len(), 1, "{warnings:#?}");
        assert_eq!(warnings[0].kind, ConfigWarningKind::UnknownKey);
        assert_eq!(warnings[0].path, "authentication.passwrod");
        // a near miss names the sibling
        let (_, near) = Config::load_report("[server]\nmax_connection = 5\n").unwrap();
        assert!(near[0].message.contains("max_connections"), "{near:#?}");

        let strict_file = "strict_config = true\n[authentication]\npasswrod = \"x\"\n";
        let error = Config::from_toml_str(strict_file).unwrap_err().to_string();
        assert!(error.contains("authentication.passwrod"), "{error}");
        let error = Config::from_toml_str_with("[authentication]\npasswrod = \"x\"\n", true)
            .unwrap_err()
            .to_string();
        assert!(error.contains("authentication.passwrod"), "{error}");
        // warn-only by default
        assert!(Config::from_toml_str("[authentication]\npasswrod = \"x\"\n").is_ok());
    }

    #[test]
    fn accept_redo_loss_cannot_be_set_in_toml_config() {
        let toml = "[storage]\naccept_redo_loss = true\n";
        let (config, warnings) = Config::load_report(toml).unwrap();
        assert!(!config.storage.accept_redo_loss);
        assert_eq!(warnings.len(), 1, "{warnings:#?}");
        assert_eq!(warnings[0].kind, ConfigWarningKind::UnknownKey);
        assert_eq!(warnings[0].path, "storage.accept_redo_loss");

        let error = Config::from_toml_str_with(toml, true).unwrap_err().to_string();
        assert!(error.contains("storage.accept_redo_loss"), "{error}");
    }

    #[test]
    fn an_unknown_section_is_reported_with_its_nearest_section() {
        let (_, warnings) = Config::load_report("[auth]\nmethod = \"md5\"\n").unwrap();
        assert_eq!(warnings.len(), 1, "{warnings:#?}");
        assert_eq!(warnings[0].kind, ConfigWarningKind::UnknownSection);
        assert!(warnings[0].message.contains("[authentication]"), "{warnings:#?}");
    }

    #[test]
    fn a_key_with_no_effect_is_reported_with_its_reason_only_when_the_file_sets_it() {
        let (_, none) = Config::load_report("[optimizer]\n").unwrap();
        assert!(none.is_empty(), "{none:#?}");
        let (_, warnings) = Config::load_report("[optimizer]\nenable_hashjoin = false\n").unwrap();
        assert_eq!(warnings.len(), 1, "{warnings:#?}");
        assert_eq!(warnings[0].kind, ConfigWarningKind::NoEffect);
        assert_eq!(warnings[0].path, "optimizer.enable_hashjoin");
        assert!(
            warnings[0].message.contains("does not read this section"),
            "{warnings:#?}"
        );
        // live keys never warn
        let (_, live) = Config::load_report("[server]\nport = 5433\nlisten_addr = \"127.0.0.1\"\n").unwrap();
        assert!(live.is_empty(), "{live:#?}");
        // strict mode refuses an inert key
        assert!(Config::from_toml_str_with("[optimizer]\nenable_hashjoin = false\n", true).is_err());
    }

    #[test]
    fn every_inert_key_names_a_real_field() {
        // A table entry that no longer names a field would warn about nothing
        // and rot silently: set each key and see the loader accept it as known.
        for (path, reason) in INERT_KEYS {
            assert!(!reason.is_empty(), "{path} needs a reason");
            let (section, key) = path.split_once('.').unwrap();
            let value = match key {
                k if k.ends_with("_secs")
                    || k.ends_with("_threads")
                    || k.ends_with("_port")
                    || k.ends_with("_bytes")
                    || k.ends_with("_ms")
                    || k.ends_with("_days")
                    || k.ends_with("_size")
                    || k.ends_with("_length") =>
                {
                    "10"
                }
                k if k.contains("cost") => "1.0",
                k if k.ends_with("_path") || k.ends_with("_file") || k == "jwt_secret" || k.ends_with("_url") => {
                    "\"x\""
                }
                "level" | "max_lock_holders" | "max_concurrent_queries" => "3",
                "default_type" => "\"Zstd\"",
                "method" => "\"trust\"",
                "partition_policy" => "\"warn\"",
                "password_hash_algorithm" => "\"argon2\"",
                "node_id" | "client_id" => "\"x\"",
                _ => "true",
            };
            let (_, warnings) = Config::load_report(&format!("[{section}]\n{key} = {value}\n")).unwrap();
            assert_eq!(warnings.len(), 1, "{path}: {warnings:#?}");
            assert_eq!(
                warnings[0].kind,
                ConfigWarningKind::NoEffect,
                "{path} is not a known key"
            );
        }
    }

    #[test]
    fn the_server_skill_sample_loads_strictly() {
        let skill = include_str!("../.claude/skills/heliosdb-nano-server/SKILL.md");
        let from = skill.find("## TOML configuration sections").unwrap();
        let block = skill[from..]
            .split("```toml\n")
            .nth(1)
            .unwrap()
            .split("```")
            .next()
            .unwrap();
        Config::from_toml_str_with(block, true).unwrap();
    }

    #[test]
    fn a_removed_replication_key_is_still_a_hard_error() {
        assert!(Config::load_report("[replication]\nobserver_hosts = ['o:1']").is_err());
    }

    #[test]
    fn authentication_debug_redacts_the_jwt_secret() {
        let config = Config::from_toml_str("[authentication]\njwt_secret = \"TOP-SECRET-VALUE\"\n").unwrap();
        let printed = format!("{:?} {:#?}", config.authentication, config);
        assert!(!printed.contains("TOP-SECRET-VALUE"), "{printed}");
        assert!(printed.contains("jwt_secret"));
    }

    #[test]
    fn replication_defaults_preserve_standalone_startup() {
        let config = Config::from_toml_str("").unwrap();
        assert_eq!(config.replication.role, "standalone");
        assert_eq!(config.replication.replication_port, 5433);
        assert_eq!(config.replication.startup_timeout_secs, 30);
        assert_eq!(config.replication.sync_mode, "async");
        assert!(config.replication.primary_host.is_none());
        assert_eq!(config.replication.standby_hosts.len(), 0);
        assert!(config.replication.node_id.is_none());
        assert_eq!(config.replication.min_acks, 1);
        assert_eq!(config.replication.sync_timeout_ms, 10_000);
        assert_eq!(config.replication.sync_timeout_action, "warn");
        assert_eq!(
            config.replication.logical_wal_retention_entries, 0,
            "the primary's redo window only"
        );
        config.validate().unwrap();
    }

    /// Sprinter 746342a0bfbb: `[vector] hnsw_m` / `hnsw_ef_construction`
    /// outside what an HNSW index can be built with are refused at load.
    #[test]
    fn vector_construction_defaults_are_bounded_at_load() {
        for bad in [
            "hnsw_m = 0",
            "hnsw_m = 1",
            "hnsw_m = 256",
            "hnsw_m = 300",
            "hnsw_ef_construction = 0",
        ] {
            let error = Config::from_toml_str(&format!("[vector]\n{bad}\n"))
                .expect_err(bad)
                .to_string();
            assert!(error.contains("vector.hnsw_"), "{bad}: {error}");
        }
        for good in ["hnsw_m = 2", "hnsw_m = 255", "hnsw_ef_construction = 1"] {
            Config::from_toml_str(&format!("[vector]\n{good}\n")).unwrap();
        }
        let mut config = Config::default();
        config.vector.hnsw_m = 400;
        assert!(config.validate().is_err());
    }

    /// Spec P2.1: the synchronous-replication settings are bounded, and the
    /// removed observer role and native-only keys are refused, not ignored.
    #[test]
    fn sync_settings_are_bounded_and_removed_keys_are_refused() {
        let config =
            Config::from_toml_str("[replication]\nmin_acks = 2\nsync_timeout_ms = 1500\nsync_timeout_action = 'FAIL'")
                .unwrap();
        config.validate().unwrap();
        assert_eq!(config.replication.min_acks, 2);
        assert_eq!(config.replication.sync_timeout_ms, 1500);
        for invalid in [
            "min_acks = 0",
            "min_acks = 65",
            "sync_timeout_ms = 0",
            "sync_timeout_ms = 86400001",
            "sync_timeout_action = 'retry'",
            "role = 'observer'",
        ] {
            let config = Config::from_toml_str(&format!("[replication]\n{invalid}")).unwrap();
            assert!(config.validate().is_err(), "accepted {invalid}");
        }
        for removed in [
            "[replication]\nobserver_hosts = ['observer.example:7433']",
            "[replication.physical]\nlisten = '127.0.0.1:5440'",
        ] {
            assert!(Config::from_toml_str(removed).is_err(), "accepted {removed}");
        }
    }

    #[test]
    fn replication_config_has_no_inline_secret_and_accepts_a_token_file() {
        // The secret is never configurable inline; only an owner-only file path is.
        assert!(
            Config::from_toml_str("[replication]\nauth_token = 'native-secret'").is_err(),
            "inline auth_token must be rejected (no secret in TOML)"
        );
        let mut config = Config::default();
        config.replication.token_file = Some(std::path::PathBuf::from("/etc/helios/replication.token"));
        config.validate().expect("a token_file path is valid");
        let rendered = format!("{:?}", config.replication);
        assert!(
            rendered.contains("/etc/helios/replication.token"),
            "token_file path should be visible: {rendered}"
        );
    }

    #[test]
    fn replication_config_round_trips_all_fields() {
        let config = Config::from_toml_str(
            r#"
            [replication]
            role = "primary"
            replication_port = 6433
            startup_timeout_secs = 17
            primary_host = "primary.example:6433"
            standby_hosts = ["10.0.0.2:6433", "[::1]:6433"]
            sync_mode = "semi-sync"
            min_acks = 3
            sync_timeout_ms = 2500
            sync_timeout_action = "fail"
            node_id = "550e8400-e29b-41d4-a716-446655440000"
            "#,
        )
        .unwrap();
        config.validate().unwrap();
        let encoded = toml::to_string(&config).unwrap();
        let decoded = Config::from_toml_str(&encoded).unwrap();
        assert_eq!(decoded.replication.role, "primary");
        assert_eq!(decoded.replication.replication_port, 6433);
        assert_eq!(decoded.replication.startup_timeout_secs, 17);
        assert_eq!(
            decoded.replication.primary_host.as_deref(),
            Some("primary.example:6433")
        );
        assert_eq!(decoded.replication.standby_hosts, ["10.0.0.2:6433", "[::1]:6433"]);
        assert_eq!(decoded.replication.sync_mode, "semi-sync");
        assert_eq!(decoded.replication.min_acks, 3);
        assert_eq!(decoded.replication.sync_timeout_ms, 2500);
        assert_eq!(decoded.replication.sync_timeout_action, "fail");
        assert_eq!(
            decoded.replication.node_id.as_deref(),
            Some("550e8400-e29b-41d4-a716-446655440000")
        );
    }

    #[test]
    fn replication_port_alias_and_unknown_fields_are_strict() {
        let config = Config::from_toml_str("[replication]\nport = 6433").unwrap();
        assert_eq!(config.replication.replication_port, 6433);
        for invalid in [
            "[replication]\nreplicaton_port = 6433",
            "[replication]\nport = 6433\nreplication_port = 7433",
            "[replication]\nstandby_hosts = 'localhost:5433'",
            "[replication]\nreplication_port = 65536",
        ] {
            assert!(Config::from_toml_str(invalid).is_err(), "accepted {invalid}");
        }
    }

    #[test]
    fn replication_validation_rejects_invalid_values() {
        for invalid in [
            "role = 'primray'",
            "sync_mode = 'eventual'",
            "replication_port = 0",
            "startup_timeout_secs = 0",
            "startup_timeout_secs = 3601",
            "node_id = 'not-a-uuid'",
            "primary_host = 'localhost'",
            "standby_hosts = ['localhost:0']",
            "standby_hosts = ['http://localhost:5433']",
        ] {
            let config = Config::from_toml_str(&format!("[replication]\n{invalid}")).unwrap();
            assert!(config.validate().is_err(), "accepted {invalid}");
        }
        // Role requirements apply to the effective configuration, after CLI overrides.
        let config = Config::from_toml_str("[replication]\nrole = 'standby'\nsync_mode = 'SEMISYNC'").unwrap();
        config.validate().unwrap();
    }

    #[test]
    fn replication_startup_timeout_accepts_bounds_and_rejects_non_integer_values() {
        for timeout in [1, 30, 3600] {
            let config = Config::from_toml_str(&format!("[replication]\nstartup_timeout_secs = {timeout}")).unwrap();
            config.validate().unwrap();
        }
        for timeout in ["-1", "1.5", "nan", "inf", "'30'", "18446744073709551616"] {
            assert!(Config::from_toml_str(&format!("[replication]\nstartup_timeout_secs = {timeout}")).is_err());
        }
    }

    #[test]
    fn replication_endpoints_accept_dns_ipv4_and_bracketed_ipv6() {
        for endpoint in [
            "localhost:5433",
            "primary.example.:5433",
            "nano_primary:5433",
            "127.0.0.1:1",
            "[::1]:65535",
            "[2001:db8::1]:5433",
        ] {
            validate_replication_endpoint(endpoint).unwrap();
        }
        for endpoint in [
            "",
            "localhost",
            ":5433",
            "localhost:",
            "localhost:0",
            "localhost:65536",
            "localhost:+5433",
            "localhost:5433:5433",
            "::1:5433",
            "[::1]:0",
            "[::invalid]:5433",
            "256.1.2.3:5433",
            "http://localhost:5433",
            "host name:5433",
            "-host:5433",
            "host..example:5433",
            "localhost:5433 ",
        ] {
            assert!(validate_replication_endpoint(endpoint).is_err(), "accepted {endpoint}");
        }
    }

    // ------------------------------------------------------------------
    // Credential hygiene: `Debug` must not print secrets
    // ------------------------------------------------------------------

    /// A `{:?}` of the API config must never render a credential.
    ///
    /// Nothing prints this struct today. That is exactly why the guard belongs in a
    /// test: the leak would arrive with the first debug log line someone adds, long
    /// after this file is out of anyone's head.
    #[test]
    fn api_config_debug_redacts_every_secret() {
        let config = ApiConfig {
            jwt_secret: "jwt-secret-value".to_string(),
            jwt_secret_is_ephemeral: false,
            anon_key: Some("anon-key-value".to_string()),
            service_role_key: Some("service-role-key-value".to_string()),
            oauth_providers: vec![OAuthProviderConfig {
                name: "google".to_string(),
                client_id: "test-client-id".to_string(),
                client_secret: "client-secret-value".to_string(),
                redirect_uri: "http://localhost:8080/auth/v1/callback".to_string(),
            }],
            ..Default::default()
        };

        let rendered = format!("{config:?}");

        for secret in [
            "jwt-secret-value",
            "anon-key-value",
            "service-role-key-value",
            "client-secret-value",
        ] {
            assert!(!rendered.contains(secret), "Debug leaked {secret}: {rendered}");
        }

        // Still useful for debugging: the non-secret fields survive.
        assert!(rendered.contains("jwt_secret_is_ephemeral: false"), "{rendered}");
        assert!(rendered.contains("test-client-id"), "{rendered}");
        assert!(rendered.contains("localhost:8080"), "{rendered}");
        assert!(rendered.contains("<redacted>"), "{rendered}");
    }

    /// An unset optional key must stay visibly unset — redaction must not turn `None`
    /// into something that looks configured.
    #[test]
    fn api_config_debug_distinguishes_none_from_a_redacted_some() {
        let unset = ApiConfig {
            jwt_secret: "k".to_string(),
            jwt_secret_is_ephemeral: true,
            anon_key: None,
            service_role_key: None,
            oauth_providers: Vec::new(),
            ..Default::default()
        };
        let rendered = format!("{unset:?}");
        assert!(rendered.contains("anon_key: None"), "{rendered}");
        assert!(rendered.contains("service_role_key: None"), "{rendered}");

        let set = ApiConfig {
            anon_key: Some("anon-key-value".to_string()),
            ..unset
        };
        let rendered = format!("{set:?}");
        assert!(rendered.contains("anon_key: Some(\"<redacted>\")"), "{rendered}");
        assert!(!rendered.contains("anon-key-value"), "{rendered}");
    }

    /// Redaction must not break config round-tripping: `Serialize`/`Deserialize` still
    /// carry the real values, because that path writes a file the operator owns.
    #[test]
    fn redaction_does_not_leak_into_serialization() {
        let config = ApiConfig {
            jwt_secret: "jwt-secret-value".to_string(),
            jwt_secret_is_ephemeral: false,
            anon_key: Some("anon-key-value".to_string()),
            service_role_key: Some("service-role-key-value".to_string()),
            oauth_providers: vec![OAuthProviderConfig {
                name: "github".to_string(),
                client_id: "test-client-id".to_string(),
                client_secret: "client-secret-value".to_string(),
                redirect_uri: "http://localhost:8080/auth/v1/callback".to_string(),
            }],
            ..Default::default()
        };

        let toml_text = toml::to_string(&config).expect("serialize");
        let round_tripped: ApiConfig = toml::from_str(&toml_text).expect("deserialize");

        assert_eq!(round_tripped.jwt_secret, "jwt-secret-value");
        assert_eq!(round_tripped.anon_key.as_deref(), Some("anon-key-value"));
        assert_eq!(
            round_tripped.service_role_key.as_deref(),
            Some("service-role-key-value")
        );
        assert_eq!(
            round_tripped
                .oauth_providers
                .first()
                .expect("one provider")
                .client_secret,
            "client-secret-value"
        );
        assert!(!toml_text.contains("<redacted>"), "{toml_text}");
    }

    /// `[[api.oauth_providers]]` must actually parse into the struct the wiring reads.
    #[test]
    fn oauth_providers_parse_from_toml() {
        let config = Config::from_toml_str(
            r#"
[[api.oauth_providers]]
name = "google"
client_id = "test-client-id"
client_secret = "test-client-secret"
redirect_uri = "http://localhost:8080/auth/v1/callback"

[[api.oauth_providers]]
name = "github"
client_id = "test-client-id-2"
client_secret = "test-client-secret-2"
redirect_uri = "http://localhost:8080/auth/v1/callback"
"#,
        )
        .expect("parse");

        assert_eq!(config.api.oauth_providers.len(), 2);
        let first = config.api.oauth_providers.first().expect("first");
        assert_eq!(first.name, "google");
        assert_eq!(first.client_id, "test-client-id");
        assert_eq!(first.redirect_uri, "http://localhost:8080/auth/v1/callback");
    }

    // ------------------------------------------------------------------
    // D3: profile bundles
    // ------------------------------------------------------------------

    #[test]
    fn test_profile_fast_applies_bundle() {
        let config = Config::from_toml_str("profile = \"fast\"").expect("parse");
        assert_eq!(config.profile, Some(ProfileConfig::Fast));
        assert_eq!(config.storage.wal_sync_mode, WalSyncModeConfig::GroupCommit);
        assert!(!config.storage.time_travel_enabled);
        assert!(!config.storage.durable_commit);
    }

    #[test]
    fn test_profile_balanced_applies_bundle() {
        let config = Config::from_toml_str("profile = \"balanced\"").expect("parse");
        assert_eq!(config.storage.wal_sync_mode, WalSyncModeConfig::GroupCommit);
        assert!(config.storage.time_travel_enabled);
    }

    #[test]
    fn test_profile_agent_applies_bundle() {
        // D6: the agent bundle = group-commit writes + time-travel ON
        // (AS OF reads and AS OF branch anchors must keep working).
        let config = Config::from_toml_str("profile = \"agent\"").expect("parse");
        assert_eq!(config.profile, Some(ProfileConfig::Agent));
        assert_eq!(config.storage.wal_sync_mode, WalSyncModeConfig::GroupCommit);
        assert!(config.storage.time_travel_enabled);
        // durable_commit untouched (defaults to false, but an explicit
        // operator value must never be downgraded — see next test).
        assert!(!config.storage.durable_commit);
        assert_eq!(ProfileConfig::Agent.as_str(), "agent");
    }

    #[test]
    fn test_agent_profile_does_not_downgrade_durable_commit() {
        let config = Config::from_toml_str(
            r#"
            profile = "agent"

            [storage]
            durable_commit = true
            "#,
        )
        .expect("parse");
        assert!(config.storage.durable_commit);
        // Bundled fields still come from the profile.
        assert_eq!(config.storage.wal_sync_mode, WalSyncModeConfig::GroupCommit);
        assert!(config.storage.time_travel_enabled);
    }

    #[test]
    fn test_profile_safe_matches_defaults() {
        let config = Config::from_toml_str("profile = \"safe\"").expect("parse");
        let defaults = Config::default();
        assert_eq!(config.storage.wal_sync_mode, defaults.storage.wal_sync_mode);
        assert_eq!(config.storage.time_travel_enabled, defaults.storage.time_travel_enabled);
        assert!(config.storage.durable_commit);
    }

    #[test]
    fn test_explicit_field_wins_over_profile() {
        // Precedence: explicit [storage] keys in the file beat the profile.
        let config = Config::from_toml_str(
            r#"
            profile = "fast"

            [storage]
            time_travel_enabled = true
            wal_sync_mode = "sync"
            "#,
        )
        .expect("parse");
        assert!(config.storage.time_travel_enabled, "explicit field must win");
        assert_eq!(config.storage.wal_sync_mode, WalSyncModeConfig::Sync);
        // Non-explicit bundled field still comes from the profile.
        assert!(!config.storage.durable_commit);
    }

    #[test]
    fn test_safe_profile_does_not_downgrade_durable_commit() {
        let config = Config::from_toml_str(
            r#"
            profile = "safe"

            [storage]
            durable_commit = true
            "#,
        )
        .expect("parse");
        assert!(config.storage.durable_commit);
    }

    #[test]
    fn test_no_profile_keeps_defaults() {
        let config = Config::from_toml_str("").expect("parse");
        assert_eq!(config.profile, None);
        assert_eq!(config.storage.wal_sync_mode, WalSyncModeConfig::Sync);
        assert!(config.storage.time_travel_enabled);
    }

    #[test]
    fn test_with_profile_constructor() {
        let config = Config::with_profile(ProfileConfig::Fast);
        assert_eq!(config.profile, Some(ProfileConfig::Fast));
        assert_eq!(config.storage.wal_sync_mode, WalSyncModeConfig::GroupCommit);
        assert!(!config.storage.time_travel_enabled);
    }

    #[test]
    fn test_unknown_profile_rejected() {
        let err = Config::from_toml_str("profile = \"ludicrous\"").expect_err("must fail");
        assert!(err.to_string().contains("Failed to parse config"));
    }

    #[test]
    fn test_v520_workload_profiles_and_aliases() {
        let oltp = Config::from_toml_str("profile = \"oltp\"").expect("oltp");
        assert_eq!(oltp.profile, Some(ProfileConfig::Oltp));
        assert_eq!(oltp.storage.wal_sync_mode, WalSyncModeConfig::GroupCommit);
        assert!(oltp.storage.time_travel_enabled);
        assert!(oltp.storage.durable_commit);
        assert_eq!(oltp.storage.cache_size, 1024 * 1024 * 1024);
        assert_eq!(oltp.storage.rocksdb_max_subcompactions, Some(2));
        assert_eq!(oltp.performance.result_cache_max_bytes, 0);
        assert_eq!(oltp.server.max_connections, 256);

        for alias in ["read_heavy", "read-heavy", "web"] {
            let cfg = Config::from_toml_str(&format!("profile = \"{alias}\"")).expect(alias);
            assert_eq!(cfg.profile, Some(ProfileConfig::ReadHeavy));
            assert_eq!(cfg.storage.cache_size, 2 * 1024 * 1024 * 1024);
            assert_eq!(cfg.performance.result_cache_max_bytes, 64 * 1024 * 1024);
            assert_eq!(cfg.performance.result_cache_max_entry_bytes, 2 * 1024 * 1024);
            assert_eq!(cfg.server.max_connections, 256);
        }

        for alias in ["analytics", "olap", "htap"] {
            let cfg = Config::from_toml_str(&format!("profile = \"{alias}\"")).expect(alias);
            assert_eq!(cfg.profile, Some(ProfileConfig::Analytics));
            assert_eq!(cfg.storage.rocksdb_max_background_jobs, Some(8));
            assert_eq!(cfg.storage.rocksdb_max_subcompactions, Some(4));
            assert_eq!(cfg.performance.join_memory_limit_mb, 4096);
            assert_eq!(cfg.performance.result_cache_max_bytes, 0);
        }

        for alias in ["vector", "rag"] {
            let cfg = Config::from_toml_str(&format!("profile = \"{alias}\"")).expect(alias);
            assert_eq!(cfg.profile, Some(ProfileConfig::Vector));
            assert_eq!(cfg.vector.hnsw_m, 32);
            assert_eq!(cfg.vector.hnsw_ef_construction, 400);
            assert!(cfg.vector.enable_pq);
            assert_eq!(cfg.server.max_connections, 128);
        }

        for alias in ["edge", "low_memory", "low-memory"] {
            let cfg = Config::from_toml_str(&format!("profile = \"{alias}\"")).expect(alias);
            assert_eq!(cfg.profile, Some(ProfileConfig::Edge));
            assert_eq!(cfg.storage.cache_size, 64 * 1024 * 1024);
            assert_eq!(cfg.storage.rocksdb_write_buffer_size, Some(16 * 1024 * 1024));
            assert_eq!(cfg.storage.rocksdb_max_write_buffer_number, Some(2));
            assert_eq!(cfg.storage.rocksdb_max_background_jobs, Some(2));
            assert_eq!(cfg.storage.rocksdb_max_subcompactions, Some(1));
            assert_eq!(cfg.storage.version_retention.as_deref(), Some("24h"));
            assert_eq!(cfg.performance.join_memory_limit_mb, 128);
            assert_eq!(cfg.server.max_connections, 64);
            cfg.validate().expect("edge config validates");
        }

        let fi = Config::from_toml_str("profile = \"fast-ingest\"").expect("fast-ingest");
        assert_eq!(fi.profile, Some(ProfileConfig::FastIngest));
        assert_eq!(fi.storage.rocksdb_write_buffer_size, Some(256 * 1024 * 1024));
        assert_eq!(fi.storage.rocksdb_level0_file_num_compaction_trigger, Some(16));
        assert_eq!(fi.storage.rocksdb_max_subcompactions, Some(4));
        assert_eq!(fi.performance.result_cache_max_bytes, 0);
    }

    #[test]
    fn test_cross_section_explicit_toml_beats_profile_and_starter_toml_is_strict_clean() {
        let cfg = Config::from_toml_str(
            r#"
            profile = "vector"

            [server]
            max_connections = 512

            [performance]
            result_cache_max_bytes = 8388608

            [vector]
            hnsw_m = 24
            "#,
        )
        .expect("parse");
        assert_eq!(cfg.server.max_connections, 512);
        assert_eq!(cfg.performance.result_cache_max_bytes, 8_388_608);
        assert_eq!(cfg.vector.hnsw_m, 24);
        // Non-overridden vector setting still comes from the profile.
        assert_eq!(cfg.vector.hnsw_ef_construction, 400);

        for &p in ProfileConfig::ALL {
            assert_eq!(ProfileConfig::parse(p.as_str()), Some(p));
            for alias in p.aliases() {
                assert_eq!(ProfileConfig::parse(alias), Some(p));
            }
            let rendered = p.render_starter_toml();
            let loaded = Config::from_toml_str_with(&rendered, true)
                .unwrap_or_else(|e| panic!("starter TOML for {} must be strict-clean: {e}", p.as_str()));
            assert_eq!(loaded.profile, Some(p));
            loaded.validate().expect("starter TOML validates");
        }
    }

    #[test]
    fn test_config_example_toml_parses() {
        // The shipped example config must always load (D3 validation gate).
        let content = include_str!("../config.example.toml");
        let config = Config::from_toml_str(content).expect("config.example.toml must parse");
        config.validate().expect("config.example.toml must validate");
        // ...with nothing the loader would warn about, strictly.
        let (_, warnings) = Config::load_report(content).expect("config.example.toml must load");
        assert!(warnings.is_empty(), "config.example.toml warns: {warnings:#?}");
        Config::from_toml_str_with(content, true).expect("config.example.toml must load strictly");
        // The example documents the safe profile semantics explicitly.
        assert_eq!(config.storage.wal_sync_mode, WalSyncModeConfig::Sync);
    }

    // ------------------------------------------------------------------
    // #103: SERIALIZABLE honesty knob
    // ------------------------------------------------------------------

    #[test]
    fn test_serializable_policy_defaults_to_enforce() {
        assert_eq!(
            StorageConfig::default().serializable_policy,
            SerializablePolicy::Enforce
        );
        let config = Config::from_toml_str("[storage]\nserializable_policy = \"enforce\"\n").expect("parse");
        assert_eq!(config.storage.serializable_policy, SerializablePolicy::Enforce);
    }

    #[test]
    fn partition_policy_defaults_to_warn_and_rejects_unknown_values() {
        assert_eq!(StorageConfig::default().partition_policy, PartitionPolicy::Warn);
        let config = Config::from_toml_str("[storage]\npartition_policy = \"error\"\n").expect("parse");
        assert_eq!(config.storage.partition_policy, PartitionPolicy::Error);
        // The setting has no effect any more, so there is no "silent-accept"
        // value to explain: an unknown value is told the setting is deprecated.
        let err = Config::from_toml_str("[storage]\npartition_policy = \"accept\"\n").expect_err("unknown value");
        assert!(err.to_string().contains("deprecated"), "{}", err);
        let err = Config::from_toml_str("[storage]\npartition_policy = \"wran\"\n").expect_err("typo");
        assert!(err.to_string().contains("partition_policy"), "{}", err);
    }

    #[test]
    fn test_serializable_policy_parses_error_and_rejects_silence() {
        let config = Config::from_toml_str("[storage]\nserializable_policy = \"error\"\n").expect("parse");
        assert_eq!(config.storage.serializable_policy, SerializablePolicy::Error);

        let config = Config::from_toml_str("[storage]\nserializable_policy = \"warn\"\n").expect("parse");
        assert_eq!(config.storage.serializable_policy, SerializablePolicy::Warn);

        // No silent-accept value exists, and asking for one says why.
        let err = Config::from_toml_str("[storage]\nserializable_policy = \"silent\"\n")
            .expect_err("silent must be rejected");
        assert!(err.to_string().contains("silent-accept"), "{}", err);

        // A typo fails config parse instead of falling back to a default.
        let err =
            Config::from_toml_str("[storage]\nserializable_policy = \"warm\"\n").expect_err("typo must be rejected");
        assert!(err.to_string().contains("serializable_policy"), "{}", err);
    }

    #[test]
    fn test_profile_round_trips_through_serialization() {
        let config = Config::with_profile(ProfileConfig::Balanced);
        let toml_str = toml::to_string(&config).expect("serialize");
        assert!(
            toml_str.starts_with("profile = \"balanced\""),
            "profile must be first: {toml_str}"
        );
        let back = Config::from_toml_str(&toml_str).expect("reparse");
        assert_eq!(back.profile, Some(ProfileConfig::Balanced));
        assert_eq!(back.storage.wal_sync_mode, WalSyncModeConfig::GroupCommit);
    }

    #[test]
    fn test_session_config_default() {
        let config = SessionConfig::default();
        assert_eq!(config.timeout_secs, 3600);
        assert_eq!(config.max_sessions_per_user, 10);
        assert_eq!(config.cleanup_interval_secs, 300);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_session_config_validation() {
        let mut config = SessionConfig::default();

        // Valid config
        assert!(config.validate().is_ok());

        // Invalid timeout
        config.timeout_secs = 0;
        assert!(config.validate().is_err());
        config.timeout_secs = 3600;

        // Invalid max sessions
        config.max_sessions_per_user = 0;
        assert!(config.validate().is_err());
        config.max_sessions_per_user = 10;

        // Invalid cleanup interval
        config.cleanup_interval_secs = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_lock_config_default() {
        let config = LockConfig::default();
        // W3.3: the default now matches the effective production spin bound
        // (was an orphaned 30000 never wired to the LockManager).
        assert_eq!(config.timeout_ms, 1000);
        assert_eq!(config.deadlock_check_interval_ms, 100);
        assert_eq!(config.max_lock_holders, 10000);
        // W3.3: statement-retry defaults OFF (behavior-preserving).
        assert_eq!(config.statement_retry_max, 3);
        assert_eq!(config.statement_retry_backoff_ms, 5);
        assert_eq!(config.statement_retry_backoff_max_ms, 100);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_lock_config_retry_backoff_bounds_validation() {
        let mut config = LockConfig::default();
        // A cap below the base leaves the jitter range empty — rejected.
        config.statement_retry_backoff_ms = 200;
        config.statement_retry_backoff_max_ms = 100;
        assert!(config.validate().is_err());
        // Equal base/cap is fine (fixed backoff).
        config.statement_retry_backoff_max_ms = 200;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_lock_config_retry_knobs_parse_from_toml() {
        let toml_str = r#"
            [locks]
            statement_retry_max = 4
            statement_retry_backoff_ms = 10
            statement_retry_backoff_max_ms = 250
        "#;
        let config: Config = toml::from_str(toml_str).expect("Failed to deserialize config");
        assert_eq!(config.locks.statement_retry_max, 4);
        assert_eq!(config.locks.statement_retry_backoff_ms, 10);
        assert_eq!(config.locks.statement_retry_backoff_max_ms, 250);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_lock_config_validation() {
        let mut config = LockConfig::default();

        // Valid config
        assert!(config.validate().is_ok());

        // Invalid timeout (too low)
        config.timeout_ms = 50;
        assert!(config.validate().is_err());
        config.timeout_ms = 30000;

        // Invalid deadlock check interval
        config.deadlock_check_interval_ms = 5;
        assert!(config.validate().is_err());
        config.deadlock_check_interval_ms = 100;

        // Invalid max lock holders
        config.max_lock_holders = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_dump_config_default() {
        let config = DumpConfig::default();
        assert!(!config.auto_dump_enabled);
        assert_eq!(config.schedule, "");
        assert_eq!(config.compression, "zstd");
        assert_eq!(config.max_dump_size_mb, 10000);
        assert_eq!(config.keep_dumps, 10);
        assert_eq!(config.dump_dir, ".dumps");
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_dump_config_validation() {
        let mut config = DumpConfig::default();

        // Valid config
        assert!(config.validate().is_ok());

        // Invalid compression type
        config.compression = "invalid".to_string();
        assert!(config.validate().is_err());
        config.compression = "zstd".to_string();

        // Valid compression types
        config.compression = "gzip".to_string();
        assert!(config.validate().is_ok());
        config.compression = "none".to_string();
        assert!(config.validate().is_ok());
        config.compression = "zstd".to_string();

        // Invalid max dump size
        config.max_dump_size_mb = 0;
        assert!(config.validate().is_err());
        config.max_dump_size_mb = 10000;

        // Valid cron schedule
        config.auto_dump_enabled = true;
        config.schedule = "0 */6 * * *".to_string();
        assert!(config.validate().is_ok());

        // Invalid cron schedule
        config.schedule = "invalid".to_string();
        assert!(config.validate().is_err());

        // Empty schedule with auto_dump_enabled is OK
        config.schedule = "".to_string();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_resource_quota_config_default() {
        let config = ResourceQuotaConfig::default();
        assert_eq!(config.memory_limit_per_user_mb, 1024);
        assert_eq!(config.max_concurrent_queries, 100);
        assert_eq!(config.query_timeout_secs, 300);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_resource_quota_config_validation() {
        let mut config = ResourceQuotaConfig::default();

        // Valid config
        assert!(config.validate().is_ok());

        // Invalid memory limit
        config.memory_limit_per_user_mb = 0;
        assert!(config.validate().is_err());
        config.memory_limit_per_user_mb = 1024;

        // Invalid max concurrent queries
        config.max_concurrent_queries = 0;
        assert!(config.validate().is_err());
        config.max_concurrent_queries = 100;

        // Invalid query timeout
        config.query_timeout_secs = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_config_with_new_sections() {
        let config = Config::default();

        // Verify new sections are initialized
        assert_eq!(config.session.timeout_secs, 3600);
        assert_eq!(config.locks.timeout_ms, 1000);
        assert_eq!(config.dump.compression, "zstd");
        assert_eq!(config.resource_quotas.memory_limit_per_user_mb, 1024);

        // Validate entire config
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_config_serialization() {
        let config = Config::default();

        // Serialize to TOML
        let toml_str = toml::to_string(&config).expect("Failed to serialize config");

        // Should contain new sections
        assert!(toml_str.contains("[session]"));
        assert!(toml_str.contains("[locks]"));
        assert!(toml_str.contains("[dump]"));
        assert!(toml_str.contains("[resource_quotas]"));
    }

    #[test]
    fn test_config_deserialization() {
        let toml_str = r#"
            [storage]
            memory_only = true
            wal_enabled = false
            wal_sync_mode = "sync"
            cache_size = 536870912
            compression = "Zstd"
            time_travel_enabled = true
            transaction_isolation = "READ_COMMITTED"

            [session]
            timeout_secs = 7200
            max_sessions_per_user = 20
            cleanup_interval_secs = 600

            [locks]
            timeout_ms = 60000
            deadlock_check_interval_ms = 200
            max_lock_holders = 20000

            [dump]
            auto_dump_enabled = true
            schedule = "0 2 * * *"
            compression = "gzip"
            max_dump_size_mb = 5000
            keep_dumps = 5
            dump_dir = "/var/dumps"

            [resource_quotas]
            memory_limit_per_user_mb = 2048
            max_concurrent_queries = 200
            query_timeout_secs = 600
        "#;

        let config: Config = toml::from_str(toml_str).expect("Failed to deserialize config");

        // Verify session config
        assert_eq!(config.session.timeout_secs, 7200);
        assert_eq!(config.session.max_sessions_per_user, 20);
        assert_eq!(config.session.cleanup_interval_secs, 600);

        // Verify lock config
        assert_eq!(config.locks.timeout_ms, 60000);
        assert_eq!(config.locks.deadlock_check_interval_ms, 200);
        assert_eq!(config.locks.max_lock_holders, 20000);

        // Verify dump config
        assert!(config.dump.auto_dump_enabled);
        assert_eq!(config.dump.schedule, "0 2 * * *");
        assert_eq!(config.dump.compression, "gzip");
        assert_eq!(config.dump.max_dump_size_mb, 5000);
        assert_eq!(config.dump.keep_dumps, 5);
        assert_eq!(config.dump.dump_dir, "/var/dumps");

        // Verify resource quota config
        assert_eq!(config.resource_quotas.memory_limit_per_user_mb, 2048);
        assert_eq!(config.resource_quotas.max_concurrent_queries, 200);
        assert_eq!(config.resource_quotas.query_timeout_secs, 600);

        // Validate entire config
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_config_with_missing_sections() {
        // Config with only storage section (old format)
        let toml_str = r#"
            [storage]
            memory_only = true
            wal_enabled = false
            wal_sync_mode = "sync"
            cache_size = 536870912
            compression = "Zstd"
            time_travel_enabled = true
            transaction_isolation = "READ_COMMITTED"
        "#;

        let config: Config = toml::from_str(toml_str).expect("Failed to deserialize config");

        // New sections should have default values
        assert_eq!(config.session.timeout_secs, 3600);
        assert_eq!(config.locks.timeout_ms, 1000);
        assert_eq!(config.dump.compression, "zstd");
        assert_eq!(config.resource_quotas.memory_limit_per_user_mb, 1024);

        // Should still validate
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_cron_schedule_validation() {
        // Valid cron schedules
        assert!(DumpConfig::validate_cron_schedule("0 */6 * * *").is_ok());
        assert!(DumpConfig::validate_cron_schedule("0 2 * * *").is_ok());
        assert!(DumpConfig::validate_cron_schedule("*/15 * * * *").is_ok());
        assert!(DumpConfig::validate_cron_schedule("0 0 1 * *").is_ok());
        assert!(DumpConfig::validate_cron_schedule("30 3 * * 0").is_ok());

        // Invalid cron schedules
        assert!(DumpConfig::validate_cron_schedule("invalid").is_err());
        assert!(DumpConfig::validate_cron_schedule("0 * * *").is_err()); // Only 4 fields
        assert!(DumpConfig::validate_cron_schedule("0 * * * * *").is_err()); // 6 fields
        assert!(DumpConfig::validate_cron_schedule("").is_err()); // Empty
    }
}

/// The replication port's source side on a primary: snapshot exports and
/// the bounded RocksDB WAL retention a physical standby continues from. The
/// port itself is `[replication] replication_port` (spec P2.1: one port,
/// protocol `NPHYS004`); its transport is TLS (`[replication] tls_enabled`,
/// spec P2.2) or token-authenticated plaintext on loopback.
///
/// `enabled` is the source's explicit switch; `start --replication-role
/// primary` with a replication token turns it on by itself (spec P1.3: a
/// physical standby cannot be built without it) unless
/// `--physical-replication=false` is given.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PhysicalReplicationConfig {
    pub enabled: bool,
    /// Existing private directory, disjoint from the live source database.
    pub export_dir: Option<std::path::PathBuf>,
    pub wal_retention_secs: u64,
    pub wal_retention_size_mb: u64,
    /// Concurrent replication sessions (standby follow and bootstrap copies);
    /// a connection beyond them is refused with `TooManySessions` and retried.
    pub max_sessions: usize,
    pub max_files: usize,
    pub max_file_bytes: u64,
    pub max_total_bytes: u64,
    pub max_chunk_bytes: usize,
    pub frame_timeout_secs: u64,
    pub operation_timeout_secs: u64,
    /// Spec P3.2 §4: a STANDBY with `cascade = true` serves its own store on
    /// its replication port (`[replication] replication_port`) like a primary:
    /// a downstream standby bootstraps from it and follows it, in the
    /// primary's sequence numbers and history. Its node-local records are
    /// stripped from what it serves, and what its WAL no longer holds comes
    /// from its own WAL archive. Needs a replication token (the downstream's
    /// authentication) and a private `export_dir` (default `<data
    /// dir>.physical-export`). Ignored on a primary. Default false.
    pub cascade: bool,
}

impl Default for PhysicalReplicationConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            export_dir: None,
            wal_retention_secs: 3600,
            wal_retention_size_mb: 1024,
            max_sessions: 2,
            max_files: 2048,
            max_file_bytes: 32 * 1024 * 1024 * 1024,
            max_total_bytes: 64 * 1024 * 1024 * 1024,
            max_chunk_bytes: 1024 * 1024,
            frame_timeout_secs: 30,
            operation_timeout_secs: 120,
            cascade: false,
        }
    }
}

impl PhysicalReplicationConfig {
    /// Pure validation permits CLI overrides to supply paths after file loading.
    /// Enabled-role, persistent-storage and file ownership checks run before open.
    pub fn validate(&self) -> crate::Result<()> {
        for (name, value, minimum, maximum) in [
            ("wal_retention_secs", self.wal_retention_secs, 60, 86400),
            ("wal_retention_size_mb", self.wal_retention_size_mb, 64, 65536),
            ("max_sessions", self.max_sessions as u64, 1, 64),
            ("max_files", self.max_files as u64, 1, 2048),
            ("max_file_bytes", self.max_file_bytes, 1, 1_u64 << 40),
            ("max_total_bytes", self.max_total_bytes, 1, 1_u64 << 40),
            ("max_chunk_bytes", self.max_chunk_bytes as u64, 1, 1024 * 1024),
            ("frame_timeout_secs", self.frame_timeout_secs, 1, 3600),
            ("operation_timeout_secs", self.operation_timeout_secs, 1, 3600),
        ] {
            if !(minimum..=maximum).contains(&value) {
                return Err(crate::Error::config(format!(
                    "replication.physical.{name} must be between {minimum} and {maximum}"
                )));
            }
        }
        if self.max_file_bytes > self.max_total_bytes {
            return Err(crate::Error::config(
                "replication.physical.max_file_bytes must not exceed max_total_bytes",
            ));
        }
        Ok(())
    }
}

/// Spec P3.1: how much free space `[replication.archive] disk_reserve` keeps
/// on the archive's filesystem — a share of the filesystem's size, or a byte
/// count. Below it the pruner removes the oldest archived segments, inside the
/// recovery window if it must: the window is shortened, the primary's writes
/// never wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskReserve {
    /// A percentage of the filesystem's total size, 0..=99.
    Percent(u8),
    /// A byte count.
    Bytes(u64),
}

impl DiskReserve {
    /// The reserve in bytes on a filesystem of `filesystem_bytes` total size.
    pub fn bytes_of(&self, filesystem_bytes: u64) -> u64 {
        match self {
            Self::Percent(percent) => {
                u64::try_from(u128::from(filesystem_bytes) * u128::from(*percent) / 100).unwrap_or(u64::MAX)
            }
            Self::Bytes(bytes) => *bytes,
        }
    }
}

impl std::fmt::Display for DiskReserve {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Percent(percent) => write!(f, "{percent}%"),
            Self::Bytes(bytes) => write!(f, "{bytes} bytes"),
        }
    }
}

/// Parse a disk reserve: a whole percentage of the filesystem's size
/// (`"10%"`, 0..=99) or a byte size in [`parse_byte_size`]'s syntax
/// (`"2GiB"`). The error quotes the value; callers add the setting name.
pub fn parse_disk_reserve(raw: &str) -> crate::Result<DiskReserve> {
    let s = raw.trim();
    let invalid = || {
        crate::Error::config(format!(
            "invalid disk reserve '{raw}': expected a percentage of the filesystem's size (\"10%\", 0..=99) or a \
             byte size (\"2GiB\")"
        ))
    };
    if let Some(digits) = s.strip_suffix('%') {
        let digits = digits.trim();
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid());
        }
        let percent: u8 = digits.parse().map_err(|_| invalid())?;
        if percent > 99 {
            return Err(invalid());
        }
        return Ok(DiskReserve::Percent(percent));
    }
    parse_byte_size(s).map(DiskReserve::Bytes).map_err(|_| invalid())
}

/// `[replication.archive]` (spec P3.1, plan §D4): the archived WAL. Every
/// write group a node applies — a primary's own, a standby's from its primary
/// — is sealed into rotating, self-describing segment files
/// (`<dir>/<history>/<epoch>/<first>-<last>.hseg`), kept for the recovery
/// window, bounded by `max_bytes` and the disk reserve, and pruned oldest
/// first. Archiving runs beside the write path, never in it: a full disk or a
/// slow archive shortens the recovery window (WARN, `heliosdb_recovery_window`)
/// and never stalls a commit.
///
/// Sizes are strings (`"64MiB"`, [`parse_byte_size`]); every key has a
/// `start` flag (`--archive*`), which wins over the file.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct ArchiveConfig {
    /// Archive on this node. Default true; it applies only to a node with a
    /// data directory and an HA role — a primary serving its replication port
    /// (a replication token), or a standby. `--archive=false`.
    pub enabled: bool,
    /// The archive directory. Default `<data dir>.archive`, beside the data
    /// directory (created owner-only); never inside the data directory, never
    /// the physical export directory. `--archive-dir`.
    pub dir: Option<std::path::PathBuf>,
    /// A segment is sealed before it would grow past this size (a single write
    /// group larger than it gets a segment of its own; groups are never
    /// split). 4KiB..=4GiB, default "64MiB". `--archive-segment-max-bytes`.
    pub segment_max_bytes: String,
    /// A non-empty segment older than this many seconds is sealed. 1..=86400,
    /// default 300. `--archive-segment-max-secs`.
    pub segment_max_secs: u64,
    /// How often a primary's archiver asks its store for new write groups, in
    /// milliseconds. 10..=60000, default 1000. `--archive-poll-ms`.
    pub poll_ms: u64,
    /// The open segment is fsynced every time this much was appended since
    /// its last fsync, and at every seal. 4KiB..=4GiB, default "8MiB".
    /// `--archive-fsync-bytes`.
    pub fsync_bytes: String,
    /// The recovery window: sealed segments whose newest write group was
    /// observed longer ago than this are pruned. Seconds or `<n>[s|m|h|d|w]`,
    /// 1s..=3650d, default "7d". `--archive-recovery-window`.
    pub recovery_window: String,
    /// Upper bound of the bytes the archive keeps; over it the oldest segments
    /// are pruned even inside the window (which is then shortened). A byte
    /// size or "unlimited" (default). `--archive-max-bytes`.
    pub max_bytes: String,
    /// Free space kept on the archive's filesystem: below it the oldest
    /// segments are pruned, inside the window if they must. A percentage of
    /// the filesystem's size or a byte size, default "10%".
    /// `--archive-disk-reserve`.
    pub disk_reserve: String,
    /// How often the pruner runs (it also runs after every seal). 1..=86400
    /// seconds, default 60. `--archive-prune-interval-secs`.
    pub prune_interval_secs: u64,
}

impl Default for ArchiveConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            dir: None,
            segment_max_bytes: Self::DEFAULT_SEGMENT_MAX_BYTES.to_string(),
            segment_max_secs: Self::DEFAULT_SEGMENT_MAX_SECS,
            poll_ms: Self::DEFAULT_POLL_MS,
            fsync_bytes: Self::DEFAULT_FSYNC_BYTES.to_string(),
            recovery_window: Self::DEFAULT_RECOVERY_WINDOW.to_string(),
            max_bytes: Self::DEFAULT_MAX_BYTES.to_string(),
            disk_reserve: Self::DEFAULT_DISK_RESERVE.to_string(),
            prune_interval_secs: Self::DEFAULT_PRUNE_INTERVAL_SECS,
        }
    }
}

impl ArchiveConfig {
    pub const DEFAULT_SEGMENT_MAX_BYTES: &str = "64MiB";
    pub const DEFAULT_SEGMENT_MAX_SECS: u64 = 300;
    pub const DEFAULT_POLL_MS: u64 = 1000;
    pub const DEFAULT_FSYNC_BYTES: &str = "8MiB";
    pub const DEFAULT_RECOVERY_WINDOW: &str = "7d";
    pub const DEFAULT_MAX_BYTES: &str = "unlimited";
    pub const DEFAULT_DISK_RESERVE: &str = "10%";
    pub const DEFAULT_PRUNE_INTERVAL_SECS: u64 = 60;
    /// Bounds of `segment_max_bytes` and `fsync_bytes`.
    pub const MIN_SEGMENT_BYTES: u64 = 4096;
    pub const MAX_SEGMENT_BYTES: u64 = 1 << 32;
    pub const MAX_SEGMENT_SECS: u64 = 86_400;
    pub const MIN_POLL_MS: u64 = 10;
    pub const MAX_POLL_MS: u64 = 60_000;
    /// Upper bound of `recovery_window`: ten years.
    pub const MAX_RECOVERY_WINDOW_SECS: u64 = 3650 * 86_400;
    pub const MAX_PRUNE_INTERVAL_SECS: u64 = 86_400;
    /// The default directory is the data directory's path plus this suffix.
    pub const DEFAULT_DIR_SUFFIX: &str = ".archive";

    fn size(key: &str, raw: &str) -> crate::Result<u64> {
        let value = parse_byte_size(raw)
            .map_err(|error| crate::Error::config(format!("replication.archive.{key}: {error}")))?;
        if !(Self::MIN_SEGMENT_BYTES..=Self::MAX_SEGMENT_BYTES).contains(&value) {
            return Err(crate::Error::config(format!(
                "replication.archive.{key} must be between {} and {} bytes (got '{raw}')",
                Self::MIN_SEGMENT_BYTES,
                Self::MAX_SEGMENT_BYTES
            )));
        }
        Ok(value)
    }

    /// `segment_max_bytes` in bytes.
    pub fn segment_max_bytes_value(&self) -> crate::Result<u64> {
        Self::size("segment_max_bytes", &self.segment_max_bytes)
    }

    /// `fsync_bytes` in bytes.
    pub fn fsync_bytes_value(&self) -> crate::Result<u64> {
        Self::size("fsync_bytes", &self.fsync_bytes)
    }

    /// `recovery_window` in seconds.
    pub fn recovery_window_secs(&self) -> crate::Result<u64> {
        let secs = parse_retention_duration_secs(&self.recovery_window).map_err(|_| {
            crate::Error::config(format!(
                "invalid replication.archive.recovery_window '{}': expected seconds or <n>[s|m|h|d|w], e.g. \"7d\"",
                self.recovery_window
            ))
        })?;
        if !(1..=Self::MAX_RECOVERY_WINDOW_SECS).contains(&secs) {
            return Err(crate::Error::config(format!(
                "replication.archive.recovery_window must be between 1s and {}s (got '{}')",
                Self::MAX_RECOVERY_WINDOW_SECS,
                self.recovery_window
            )));
        }
        Ok(secs)
    }

    /// `max_bytes`: `None` for "unlimited".
    pub fn max_bytes_value(&self) -> crate::Result<Option<u64>> {
        let value = parse_byte_size_or_unlimited(&self.max_bytes)
            .map_err(|error| crate::Error::config(format!("replication.archive.max_bytes: {error}")))?;
        if value == Some(0) {
            return Err(crate::Error::config(
                "replication.archive.max_bytes must be at least 1 byte, or \"unlimited\"",
            ));
        }
        Ok(value)
    }

    /// `disk_reserve`, parsed.
    pub fn disk_reserve_value(&self) -> crate::Result<DiskReserve> {
        parse_disk_reserve(&self.disk_reserve)
            .map_err(|error| crate::Error::config(format!("replication.archive.disk_reserve: {error}")))
    }

    /// Check every key without touching the file system (the directory is
    /// checked against the data directory by [`Self::resolve_dir`] at start).
    pub fn validate(&self) -> crate::Result<()> {
        self.segment_max_bytes_value()?;
        self.fsync_bytes_value()?;
        self.recovery_window_secs()?;
        self.max_bytes_value()?;
        self.disk_reserve_value()?;
        for (name, value, minimum, maximum) in [
            ("segment_max_secs", self.segment_max_secs, 1, Self::MAX_SEGMENT_SECS),
            ("poll_ms", self.poll_ms, Self::MIN_POLL_MS, Self::MAX_POLL_MS),
            (
                "prune_interval_secs",
                self.prune_interval_secs,
                1,
                Self::MAX_PRUNE_INTERVAL_SECS,
            ),
        ] {
            if !(minimum..=maximum).contains(&value) {
                return Err(crate::Error::config(format!(
                    "replication.archive.{name} must be between {minimum} and {maximum}"
                )));
            }
        }
        if self.dir.as_ref().is_some_and(|dir| dir.as_os_str().is_empty()) {
            return Err(crate::Error::config(
                "replication.archive.dir is empty; omit it for the default <data dir>.archive",
            ));
        }
        Ok(())
    }

    /// The archive directory of a node whose data directory is `data_dir`:
    /// `dir` when set, else `<data dir>.archive` beside it; absolute either
    /// way. Refused when it is the data directory or inside it (a data
    /// directory holds only its store, and a physical standby refuses any
    /// other file there) or when it is the physical export directory
    /// `export_dir`. The directory is not created here.
    pub fn resolve_dir(
        &self,
        data_dir: &std::path::Path,
        export_dir: Option<&std::path::Path>,
    ) -> crate::Result<std::path::PathBuf> {
        let data = absolute_path(data_dir)?;
        let dir = match &self.dir {
            Some(dir) => absolute_path(dir)?,
            None => {
                let (Some(parent), Some(name)) = (data.parent(), data.file_name()) else {
                    return Err(crate::Error::config(
                        "cannot derive the archive directory from the data directory; set [replication.archive] dir \
                         (--archive-dir)",
                    ));
                };
                let mut leaf = name.to_os_string();
                leaf.push(Self::DEFAULT_DIR_SUFFIX);
                parent.join(leaf)
            }
        };
        let resolved = resolve_existing_prefix(&dir);
        if resolved.starts_with(resolve_existing_prefix(&data)) {
            return Err(crate::Error::config(format!(
                "replication.archive.dir {} is inside the data directory {}: a data directory holds only its store \
                 (a physical standby refuses any other file there); use a sibling, such as the default \
                 <data dir>.archive",
                dir.display(),
                data.display()
            )));
        }
        if let Some(export) = export_dir {
            if resolve_existing_prefix(&absolute_path(export)?) == resolved {
                return Err(crate::Error::config(format!(
                    "replication.archive.dir {} is the physical export directory ([replication.physical] \
                     export_dir): checkpoints and archived segments need directories of their own",
                    dir.display()
                )));
            }
        }
        Ok(dir)
    }
}

/// `path` made absolute against the working directory.
fn absolute_path(path: &std::path::Path) -> crate::Result<std::path::PathBuf> {
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    let cwd = std::env::current_dir()
        .map_err(|error| crate::Error::config(format!("cannot resolve {}: {error}", path.display())))?;
    Ok(cwd.join(path))
}

/// `path` with its longest existing ancestor canonicalized (symlinks and `..`
/// resolved) and the rest appended as written, so two spellings of one
/// location compare equal whether or not it exists yet.
fn resolve_existing_prefix(path: &std::path::Path) -> std::path::PathBuf {
    let mut existing = path.to_path_buf();
    let mut rest: Vec<std::ffi::OsString> = Vec::new();
    loop {
        if let Ok(mut resolved) = existing.canonicalize() {
            for part in rest.iter().rev() {
                resolved.push(part);
            }
            return resolved;
        }
        match (existing.parent(), existing.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name.to_os_string());
                existing = parent.to_path_buf();
            }
            _ => return path.to_path_buf(),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod archive_config_tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;

    /// Spec P3.1: the archive is on by default with a seven-day window,
    /// 64 MiB / 300 s segments, no byte cap and a 10 % disk reserve.
    #[test]
    fn archive_defaults_are_on_with_a_seven_day_window() {
        let config = ReplicationConfig::default();
        config.validate().unwrap();
        let archive = &config.archive;
        assert!(archive.enabled);
        assert!(archive.dir.is_none());
        assert_eq!(archive.segment_max_bytes_value().unwrap(), 64 * MIB);
        assert_eq!(archive.segment_max_secs, 300);
        assert_eq!(archive.poll_ms, 1000);
        assert_eq!(archive.fsync_bytes_value().unwrap(), 8 * MIB);
        assert_eq!(archive.recovery_window_secs().unwrap(), 7 * 86_400);
        assert_eq!(archive.max_bytes_value().unwrap(), None);
        assert_eq!(archive.disk_reserve_value().unwrap(), DiskReserve::Percent(10));
        assert_eq!(archive.prune_interval_secs, 60);
        // `Debug` names every key, nested under the replication section.
        let rendered = format!("{config:?}");
        for key in [
            "archive",
            "enabled",
            "dir",
            "segment_max_bytes",
            "segment_max_secs",
            "poll_ms",
            "fsync_bytes",
            "recovery_window",
            "max_bytes",
            "disk_reserve",
            "prune_interval_secs",
        ] {
            assert!(rendered.contains(key), "{key} missing from {rendered}");
        }
    }

    #[test]
    fn archive_config_is_strict_and_bounded() {
        let config: ReplicationConfig = toml::from_str(
            "[archive]\nenabled = false\ndir = '/srv/archive'\nsegment_max_bytes = '4KiB'\nsegment_max_secs = 1\n\
             poll_ms = 10\nfsync_bytes = '1GiB'\nrecovery_window = '2s'\nmax_bytes = '16GiB'\n\
             disk_reserve = '2GiB'\nprune_interval_secs = 1",
        )
        .unwrap();
        config.validate().unwrap();
        assert!(!config.archive.enabled);
        assert_eq!(config.archive.segment_max_bytes_value().unwrap(), 4096);
        assert_eq!(config.archive.recovery_window_secs().unwrap(), 2);
        assert_eq!(config.archive.max_bytes_value().unwrap(), Some(16 * 1024 * MIB));
        assert_eq!(
            config.archive.disk_reserve_value().unwrap(),
            DiskReserve::Bytes(2 * 1024 * MIB)
        );
        assert!(
            toml::from_str::<ReplicationConfig>("[archive]\nunknown = 1").is_err(),
            "unknown keys are refused"
        );
        for (field, value) in [
            ("segment_max_bytes", "'4095'"),
            ("segment_max_bytes", "'5GiB'"),
            ("segment_max_bytes", "'big'"),
            ("segment_max_secs", "0"),
            ("segment_max_secs", "86401"),
            ("poll_ms", "9"),
            ("poll_ms", "60001"),
            ("fsync_bytes", "'1'"),
            ("recovery_window", "'0'"),
            ("recovery_window", "'soon'"),
            ("recovery_window", "'3651d'"),
            ("max_bytes", "'0'"),
            ("max_bytes", "'lots'"),
            ("disk_reserve", "'100%'"),
            ("disk_reserve", "'ten percent'"),
            ("prune_interval_secs", "0"),
            ("dir", "''"),
        ] {
            let config: ReplicationConfig = toml::from_str(&format!("[archive]\n{field} = {value}")).unwrap();
            let error = config.validate().expect_err(&format!("{field} = {value}")).to_string();
            assert!(error.contains("replication.archive"), "{field} = {value}: {error}");
        }
    }

    #[test]
    fn disk_reserve_takes_a_percentage_or_a_byte_size() {
        assert_eq!(parse_disk_reserve("10%").unwrap(), DiskReserve::Percent(10));
        assert_eq!(parse_disk_reserve(" 0 % ").unwrap(), DiskReserve::Percent(0));
        assert_eq!(parse_disk_reserve("99%").unwrap(), DiskReserve::Percent(99));
        assert_eq!(parse_disk_reserve("2GiB").unwrap(), DiskReserve::Bytes(2 * 1024 * MIB));
        assert_eq!(parse_disk_reserve("4096").unwrap(), DiskReserve::Bytes(4096));
        for raw in ["", "%", "100%", "-1%", "1.5%", "10%%", "ten", "5PB"] {
            let error = parse_disk_reserve(raw).expect_err(raw).to_string();
            assert!(error.contains("invalid disk reserve"), "{raw}: {error}");
        }
        assert_eq!(DiskReserve::Percent(10).bytes_of(1000), 100);
        assert_eq!(DiskReserve::Percent(50).bytes_of(u64::MAX), u64::MAX / 2);
        assert_eq!(DiskReserve::Bytes(7).bytes_of(1000), 7);
        assert_eq!(DiskReserve::Percent(10).to_string(), "10%");
    }

    /// Spec P3.1: `<data dir>.archive` by default; a directory inside the data
    /// directory, or the export directory, is refused naming the key.
    #[test]
    fn the_archive_directory_defaults_beside_the_data_directory_and_never_inside_it() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("node");
        let config = ArchiveConfig::default();
        assert_eq!(
            config.resolve_dir(&data, None).unwrap(),
            root.path().join("node.archive")
        );
        std::fs::create_dir(&data).unwrap();
        assert_eq!(
            config.resolve_dir(&data, None).unwrap(),
            root.path().join("node.archive")
        );
        for inside in [data.clone(), data.join("archive"), data.join("x").join("..").join("y")] {
            let config = ArchiveConfig {
                dir: Some(inside.clone()),
                ..ArchiveConfig::default()
            };
            let error = config.resolve_dir(&data, None).expect_err("inside").to_string();
            assert!(
                error.contains("replication.archive.dir") && error.contains("inside the data directory"),
                "{}: {error}",
                inside.display()
            );
        }
        let export = root.path().join("node.physical-export");
        std::fs::create_dir(&export).unwrap();
        let config = ArchiveConfig {
            dir: Some(export.clone()),
            ..ArchiveConfig::default()
        };
        let error = config
            .resolve_dir(&data, Some(&export))
            .expect_err("export")
            .to_string();
        assert!(error.contains("physical export directory"), "{error}");
        let sibling = ArchiveConfig {
            dir: Some(root.path().join("elsewhere")),
            ..ArchiveConfig::default()
        };
        assert_eq!(
            sibling.resolve_dir(&data, Some(&export)).unwrap(),
            root.path().join("elsewhere")
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod physical_config_tests {
    use super::*;
    #[test]
    fn physical_defaults_are_disabled_and_bounded() {
        let config = ReplicationConfig::default();
        assert!(!config.physical.enabled);
        assert_eq!(config.physical.wal_retention_secs, 3600);
        assert_eq!(config.physical.wal_retention_size_mb, 1024);
        config.validate().unwrap();
    }
    #[test]
    fn physical_config_is_strict_and_bounded() {
        let config: ReplicationConfig =
            toml::from_str("[physical]\nenabled=true\nwal_retention_secs=60\nwal_retention_size_mb=64").unwrap();
        config.validate().unwrap();
        for text in [
            "[physical]\nunknown=true",
            "[physical]\nwal_retention_secs=-1",
            "[physical]\nenabled='yes'",
        ] {
            assert!(toml::from_str::<ReplicationConfig>(text).is_err(), "{text}");
        }
        for (field, value) in [
            ("wal_retention_secs", "0"),
            ("wal_retention_secs", "86401"),
            ("wal_retention_size_mb", "63"),
            ("wal_retention_size_mb", "65537"),
            ("max_sessions", "0"),
            ("max_sessions", "65"),
            ("max_files", "2049"),
            ("max_chunk_bytes", "1048577"),
            ("max_total_bytes", "1099511627777"),
            ("max_file_bytes", "68719476737"),
            ("frame_timeout_secs", "0"),
            ("operation_timeout_secs", "3601"),
        ] {
            let config: ReplicationConfig = toml::from_str(&format!("[physical]\n{field}={value}")).unwrap();
            assert!(config.validate().is_err(), "{field}={value}");
        }
    }
    /// Spec P2.1: the physical endpoint is the replication port; the separate
    /// `listen` (and its "+7" derived default) is gone, and refused.
    #[test]
    fn the_physical_section_has_no_endpoint_of_its_own() {
        for text in ["[physical]\nlisten='127.0.0.1:5440'", "[physical]\nlisten=''"] {
            assert!(toml::from_str::<ReplicationConfig>(text).is_err(), "{text}");
        }
        PhysicalReplicationConfig::default().validate().unwrap();
    }
    /// Spec P2.2: the replication TLS keys are flat `[replication]` keys,
    /// default off, and the combinations that cannot work are refused
    /// before any file is read.
    #[test]
    fn replication_tls_settings_default_and_validate() {
        let config = ReplicationConfig::default();
        assert!(!config.tls_enabled && config.primary_tls.is_none());
        assert!(!config.primary_tls_for(false) && config.primary_tls_for(true));
        assert_eq!(config.snapshot_export_lease_secs, 3600);
        assert_eq!(config.snapshot_export_max_leases, 4);
        let config: ReplicationConfig = toml::from_str(
            "tls_enabled = true\ntls_cert_path = '/c.pem'\ntls_key_path = '/k.pem'\ntls_ca_path = '/ca.pem'\n\
             tls_post_quantum = false\nprimary_tls = false\nprimary_tls_ca_path = '/pca.pem'\n\
             primary_tls_server_name = 'db.example'\nprimary_tls_client_cert_path = '/cc.pem'\n\
             primary_tls_client_key_path = '/ck.pem'\nsnapshot_export_lease_secs = 0\n\
             snapshot_export_max_leases = 64",
        )
        .unwrap();
        config.validate().unwrap();
        assert!(!config.primary_tls_for(true), "an explicit primary_tls = false wins");
        assert_eq!(config.tls_post_quantum, Some(false));
        let config: ReplicationConfig = toml::from_str("primary_tls_server_name = '127.0.0.2'").unwrap();
        config.validate().unwrap();
        for text in [
            "tls_cert_path = '/c.pem'",
            "primary_tls_client_key_path = '/ck.pem'",
            "primary_tls_server_name = ''",
            "primary_tls_server_name = 'not a name'",
            "primary_tls_insecure_skip_verify = true",
            "snapshot_export_lease_secs = 604801",
            "snapshot_export_max_leases = 0",
            "snapshot_export_max_leases = 65",
        ] {
            let config: ReplicationConfig = toml::from_str(text).unwrap();
            assert!(config.validate().is_err(), "{text}");
        }
        let config: ReplicationConfig =
            toml::from_str("primary_tls_insecure_skip_verify = true\nallow_insecure_remote = true").unwrap();
        config.validate().unwrap();
        assert!(
            toml::from_str::<ReplicationConfig>("tls = true").is_err(),
            "unknown keys stay refused"
        );
    }

    #[test]
    fn standby_posture_settings_default_and_validate() {
        let config = ReplicationConfig::default();
        config.validate().unwrap();
        assert_eq!(
            config.max_standby_lag_duration().unwrap(),
            std::time::Duration::from_secs(30)
        );
        assert!(!config.exit_on_unrecoverable());
        let config: ReplicationConfig = toml::from_str("max_standby_lag = '2m'\non_unrecoverable = 'EXIT'").unwrap();
        config.validate().unwrap();
        assert_eq!(
            config.max_standby_lag_duration().unwrap(),
            std::time::Duration::from_secs(120)
        );
        assert!(config.exit_on_unrecoverable());
        let config: ReplicationConfig = toml::from_str("max_standby_lag = '0'").unwrap();
        assert_eq!(config.max_standby_lag_duration().unwrap(), std::time::Duration::ZERO);
        for text in [
            "max_standby_lag = 'soon'",
            "max_standby_lag = '2d'",
            "on_unrecoverable = 'restart'",
        ] {
            let config: ReplicationConfig = toml::from_str(text).unwrap();
            assert!(config.validate().is_err(), "{text}");
        }
    }

    /// Spec P5.2 §4: the online promotion's settings.
    #[test]
    fn online_promotion_settings_default_and_validate() {
        let config = ReplicationConfig::default();
        assert!(config.promote_allows_unfenced(), "allow by default (failover)");
        assert_eq!(
            config.promote_fence_timeout_duration().unwrap(),
            std::time::Duration::from_secs(10)
        );
        let config: ReplicationConfig =
            toml::from_str("promote_without_fence = 'REFUSE'\npromote_fence_timeout = '2m'").unwrap();
        config.validate().unwrap();
        assert!(!config.promote_allows_unfenced());
        assert_eq!(
            config.promote_fence_timeout_duration().unwrap(),
            std::time::Duration::from_secs(120)
        );
        for text in [
            "promote_without_fence = 'sometimes'",
            "promote_fence_timeout = '0'",
            "promote_fence_timeout = '2h'",
            "promote_fence_timeout = 'later'",
        ] {
            let config: ReplicationConfig = toml::from_str(text).unwrap();
            assert!(config.validate().is_err(), "{text}");
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod byte_size_tests {
    use super::*;

    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * KIB;
    const GIB: u64 = 1024 * MIB;
    const TIB: u64 = 1024 * GIB;

    #[test]
    fn plain_numbers_are_bytes() {
        assert_eq!(parse_byte_size("0").unwrap(), 0);
        assert_eq!(parse_byte_size("123").unwrap(), 123);
        assert_eq!(parse_byte_size("123B").unwrap(), 123);
        assert_eq!(parse_byte_size("18446744073709551615").unwrap(), u64::MAX);
    }

    #[test]
    fn every_unit_spelling_is_binary_and_case_insensitive() {
        for (unit, scale) in [("K", KIB), ("M", MIB), ("G", GIB), ("T", TIB)] {
            for spelling in [unit.to_string(), format!("{unit}B"), format!("{unit}iB")] {
                for text in [spelling.clone(), spelling.to_lowercase(), spelling.to_uppercase()] {
                    assert_eq!(parse_byte_size(&format!("3{text}")).unwrap(), 3 * scale, "3{text}");
                }
            }
        }
        assert_eq!(parse_byte_size("512KiB").unwrap(), 512 * KIB);
        assert_eq!(parse_byte_size("16GiB").unwrap(), 16 * GIB);
        assert_eq!(parse_byte_size("1T").unwrap(), TIB);
    }

    #[test]
    fn whitespace_around_the_number_and_unit_is_ignored() {
        assert_eq!(parse_byte_size("  16 GiB  ").unwrap(), 16 * GIB);
        assert_eq!(parse_byte_size("\t2g\n").unwrap(), 2 * GIB);
    }

    #[test]
    fn overflow_is_an_error_not_a_wrap() {
        assert_eq!(parse_byte_size("16777215T").unwrap(), 16_777_215 * TIB);
        for raw in ["16777216T", "18446744073709551616", "99999999999999999999999K"] {
            let err = parse_byte_size(raw).expect_err(raw).to_string();
            assert!(err.contains("overflows"), "{raw}: {err}");
        }
    }

    #[test]
    fn empty_and_malformed_values_are_errors() {
        let empty = parse_byte_size("   ").expect_err("blank").to_string();
        assert!(empty.contains("empty"), "{empty}");
        for raw in [
            "GiB",
            "1.5G",
            "-5",
            "+5",
            "5 G iB",
            "5PB",
            "0x10",
            "unlimited",
            "5 bytes",
        ] {
            let err = parse_byte_size(raw).expect_err(raw).to_string();
            assert!(err.contains("invalid byte size") && err.contains(raw), "{raw}: {err}");
        }
    }

    #[test]
    fn unlimited_is_none_only_where_allowed() {
        assert_eq!(parse_byte_size_or_unlimited("unlimited").unwrap(), None);
        assert_eq!(parse_byte_size_or_unlimited(" UNLIMITED ").unwrap(), None);
        assert_eq!(parse_byte_size_or_unlimited("64MiB").unwrap(), Some(64 * MIB));
        assert!(parse_byte_size_or_unlimited("").is_err());
        assert!(parse_byte_size_or_unlimited("limitless").is_err());
    }
}

/// `[mcp]`: how an MCP server runs. Every MCP session runs as a database role:
/// the stdio server as `mcp serve --role <name>`, the HTTP mount as the role
/// its bearer token maps to (`tokens`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct McpConfig {
    /// Whether the HTTP MCP mount is enabled (`None` or `Some(true)` = enabled).
    pub enabled: Option<bool>,
    /// Optional dedicated TCP bind address for MCP (`host:port`).
    pub bind: Option<String>,
    /// Optional HTTP mount path (default `"/mcp"`).
    pub mount_path: Option<String>,
    /// Allow a superuser role to serve MCP.
    pub allow_superuser: bool,
    /// Allow several statements in one `query` call.
    pub allow_batches: bool,
    /// Automatically open an isolated session branch for mutating sessions.
    pub auto_session_branch: bool,
    /// Automatically route mutating MCP tool calls into a SpecTX proposal instead of `main`.
    pub proposal_by_default: bool,
    /// Bearer tokens of the HTTP mount, each mapped to exactly one role via file.
    pub tokens: Vec<McpTokenConfig>,
    /// Inline role-to-token map (`[mcp.role_tokens] role = "token"`).
    pub role_tokens: std::collections::BTreeMap<String, String>,
    /// Default per-statement timeout in milliseconds for MCP calls.
    pub statement_timeout_ms: Option<u64>,
    /// Sliding-window tool call rate limit per minute per session.
    pub rate_limit_per_minute: Option<u32>,
    /// Maximum live `_mcp_*` session branches per role.
    pub max_branches_per_role: Option<usize>,
    /// Maximum storage bytes allowed in a session branch before merge.
    pub max_branch_bytes: Option<u64>,
    /// Default TTL in milliseconds for newly opened session branches.
    pub session_branch_ttl_ms: Option<u64>,
    /// Maximum rows one tool call returns (the rest is cut, `truncated: true`).
    pub max_rows: Option<usize>,
    /// Maximum bytes of rows one tool call returns.
    pub max_bytes: Option<usize>,
    /// Maximum tool calls over a session's life.
    pub max_calls: Option<u64>,
    /// Maximum tool calls of one session running at once.
    pub max_concurrent: Option<usize>,
    /// Per-role statement-class policy: `[mcp.role.<name>] allow = [...]`.
    #[serde(rename = "role")]
    pub roles: std::collections::BTreeMap<String, McpRoleConfig>,
}

impl McpConfig {
    /// Validate `[mcp]` configuration values.
    pub fn validate(&self) -> crate::Result<()> {
        const KNOWN_CLASSES: &[&str] = &["select", "insert", "update", "delete", "ddl", "branch"];
        if let Some(ref bind) = self.bind {
            if bind.parse::<std::net::SocketAddr>().is_err() {
                return Err(crate::Error::config(format!(
                    "[mcp] bind \"{bind}\" is not a valid socket address (expected host:port)"
                )));
            }
        }
        if let Some(ref mount) = self.mount_path {
            if mount.is_empty() || !mount.starts_with('/') {
                return Err(crate::Error::config(format!(
                    "[mcp] mount_path \"{mount}\" must start with '/'"
                )));
            }
        }
        if self.max_rows == Some(0) {
            return Err(crate::Error::config("[mcp] max_rows must be greater than 0"));
        }
        if self.max_bytes == Some(0) {
            return Err(crate::Error::config("[mcp] max_bytes must be greater than 0"));
        }
        if self.max_calls == Some(0) {
            return Err(crate::Error::config("[mcp] max_calls must be greater than 0"));
        }
        if self.max_concurrent == Some(0) {
            return Err(crate::Error::config("[mcp] max_concurrent must be greater than 0"));
        }
        if self.rate_limit_per_minute == Some(0) {
            return Err(crate::Error::config(
                "[mcp] rate_limit_per_minute must be greater than 0",
            ));
        }
        for entry in &self.tokens {
            if entry.role.trim().is_empty() {
                return Err(crate::Error::config("[[mcp.tokens]] role must not be empty"));
            }
            if entry.token_file.as_os_str().is_empty() {
                return Err(crate::Error::config("[[mcp.tokens]] token_file must not be empty"));
            }
        }
        let mut seen_inline = std::collections::BTreeSet::new();
        for (role, tok) in &self.role_tokens {
            if role.trim().is_empty() {
                return Err(crate::Error::config("[mcp.role_tokens] role name must not be empty"));
            }
            let trimmed = tok.trim();
            if trimmed.is_empty() {
                return Err(crate::Error::config(format!(
                    "[mcp.role_tokens] token for role \"{role}\" must not be empty"
                )));
            }
            if !seen_inline.insert(trimmed.to_string()) {
                return Err(crate::Error::config(
                    "[mcp.role_tokens] duplicate token: each token maps to one role",
                ));
            }
        }
        for (role, cfg) in &self.roles {
            if let Some(ref classes) = cfg.allow {
                for class in classes {
                    let norm = class.trim().to_ascii_lowercase();
                    if !KNOWN_CLASSES.contains(&norm.as_str()) {
                        return Err(crate::Error::config(format!(
                            "[mcp.role.{role}] unknown statement class \"{class}\""
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

/// One `[[mcp.tokens]]` entry: a file holding the bearer token, and its role.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct McpTokenConfig {
    pub token_file: PathBuf,
    pub role: String,
}

/// `[mcp.role.<name>]`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct McpRoleConfig {
    /// Statement classes the role may run through MCP: any of `select`,
    /// `insert`, `update`, `delete`, `ddl`, `branch`. Absent: all.
    pub allow: Option<Vec<String>>,
}
