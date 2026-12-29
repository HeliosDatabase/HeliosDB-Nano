//! ONE parameter registry behind every way of reading a setting.
//!
//! `SHOW <name>`, `SHOW ALL`, `pg_settings`, `current_setting('<name>')` and the
//! PostgreSQL startup `ParameterStatus` burst used to answer from five separate
//! tables, and they disagreed: `server_version` alone had three answers
//! (`18.0 (PG Wire Protocol v3.0; HeliosDB Nano x)`, `17.0` and the crate version). Every reader now
//! goes through [`PARAMS`] for the list of names and [`current_value`] for the
//! value, so a name is known everywhere or nowhere and has one value.
//!
//! Where a value is STORED is unchanged:
//!
//! * a user-settable GUC lives on the session (`SessionScopedState`), read
//!   through [`crate::session_guc_tls`], falling back to the registry default;
//! * a server-level parameter lives in the handle's [`SessionSettings`], which
//!   the engine publishes here by storage-engine instance so the storage-less
//!   evaluator can read it ([`publish_server_settings`]);
//! * a handful of compatibility names have a fixed answer, because this engine
//!   does not vary them (it always speaks UTF8, reads ISO dates, runs READ
//!   COMMITTED). `SET` of those is accepted and shadowed, exactly as before.

use super::settings::{default_value, is_server_level, is_user_settable, render_value, SessionSettings};
use std::collections::HashMap;
use std::sync::{OnceLock, RwLock, Weak};

/// The PostgreSQL major version this server reports, on every surface.
pub const PG_COMPAT_VERSION: &str = "18.0";
/// `server_version_num` for [`PG_COMPAT_VERSION`].
pub const PG_COMPAT_VERSION_NUM: &str = "180000";

/// `server_version` as every surface reports it: `18.0 (PG Wire Protocol v3.0; HeliosDB Nano 5.5.1)`.
pub fn pg_server_version_string() -> String {
    format!(
        "{PG_COMPAT_VERSION} (PG Wire Protocol v3.0; HeliosDB Nano {})",
        env!("CARGO_PKG_VERSION")
    )
}

/// `version()`: `PostgreSQL 18.0 (PG Wire Protocol v3.0; HeliosDB Nano 5.5.1)`.
pub fn pg_version_function_string() -> String {
    format!("PostgreSQL {}", pg_server_version_string())
}

/// Who may change a parameter, in `pg_settings.context` terms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParamContext {
    /// Set per session by any client.
    User,
    /// Set for the whole server; this engine accepts `SET` of it on the
    /// embedded path but applies it to every session of the handle.
    Superuser,
    /// Set in the config file or by `ALTER SYSTEM`; a reload applies it.
    Sighup,
    /// Fixed when the server starts.
    Postmaster,
    /// A compile-time or computed fact; cannot be set.
    Internal,
}

impl ParamContext {
    /// The `pg_settings.context` spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            ParamContext::User => "user",
            ParamContext::Superuser => "superuser",
            ParamContext::Sighup => "sighup",
            ParamContext::Postmaster => "postmaster",
            ParamContext::Internal => "internal",
        }
    }
}

/// One known parameter.
#[derive(Debug, Clone, Copy)]
pub struct ParamDef {
    /// Lower-case name: the lookup key. [`display_name`] gives the spelling
    /// `SHOW ALL` and `pg_settings` print.
    pub name: &'static str,
    /// `pg_settings.category`.
    pub category: &'static str,
    /// `pg_settings.short_desc` and the `SHOW ALL` description. A parameter that
    /// is stored but read by nothing says so here.
    pub short_desc: &'static str,
    /// `pg_settings.context`.
    pub context: ParamContext,
    /// `pg_settings.vartype`: bool, integer, string, enum.
    pub vartype: &'static str,
    /// `pg_settings.unit`.
    pub unit: Option<&'static str>,
}

const fn p(
    name: &'static str,
    category: &'static str,
    short_desc: &'static str,
    context: ParamContext,
    vartype: &'static str,
    unit: Option<&'static str>,
) -> ParamDef {
    ParamDef {
        name,
        category,
        short_desc,
        context,
        vartype,
        unit,
    }
}

use ParamContext::{Internal, Postmaster, Sighup, Superuser, User};

const NO_EFFECT: &str = " (accepted; nothing in this engine reads it yet)";

/// Every parameter this server knows, sorted by name. `SHOW ALL` and
/// `pg_settings` list exactly these rows.
pub static PARAMS: &[ParamDef] = &[
    p(
        "application_name",
        "Reporting and Logging / What to Log",
        "Sets the application name to be reported in statistics and logs.",
        User,
        "string",
        None,
    ),
    p(
        "authentication_timeout",
        "Connections and Authentication / Authentication",
        "Sets the maximum allowed time to complete client authentication.",
        Postmaster,
        "integer",
        Some("ms"),
    ),
    p(
        "branch_mode",
        "HeliosDB / Branching",
        "Default storage mode for newly created branches (soft, hard, eager, adaptive, ephemeral).",
        User,
        "enum",
        None,
    ),
    p(
        "bulk_load_mode",
        "HeliosDB",
        "Defers index and constraint maintenance for bulk inserts on this session.",
        User,
        "bool",
        None,
    ),
    p(
        "check_function_bodies",
        "Client Connection Defaults / Statement Behavior",
        "Check routine bodies during CREATE FUNCTION and CREATE PROCEDURE.",
        User,
        "bool",
        None,
    ),
    p(
        "client_encoding",
        "Client Connection Defaults / Locale and Formatting",
        "Sets the client's character set encoding (always UTF8 here).",
        User,
        "string",
        None,
    ),
    p(
        "compression_level",
        "HeliosDB",
        "Compression level of the default codec.",
        Superuser,
        "integer",
        None,
    ),
    p(
        "datestyle",
        "Client Connection Defaults / Locale and Formatting",
        "Sets the display format for date and time values (always ISO, MDY here).",
        User,
        "string",
        None,
    ),
    p(
        "default_compression",
        "HeliosDB",
        "Default on-disk compression codec.",
        Superuser,
        "enum",
        None,
    ),
    p(
        "default_transaction_isolation",
        "Client Connection Defaults / Statement Behavior",
        "Sets the transaction isolation level of each new transaction.",
        User,
        "enum",
        None,
    ),
    p(
        "default_transaction_read_only",
        "Client Connection Defaults / Statement Behavior",
        "Sets the default read-only status of new transactions.",
        User,
        "bool",
        None,
    ),
    p(
        "enable_hashjoin",
        "Query Tuning / Planner Method Configuration",
        "Enables the planner's use of hash join plans.",
        User,
        "bool",
        None,
    ),
    p(
        "enable_indexscan",
        "Query Tuning / Planner Method Configuration",
        "Enables the planner's use of index-scan plans.",
        User,
        "bool",
        None,
    ),
    p(
        "enable_mergejoin",
        "Query Tuning / Planner Method Configuration",
        "Enables the planner's use of merge join plans.",
        User,
        "bool",
        None,
    ),
    p(
        "enable_nestloop",
        "Query Tuning / Planner Method Configuration",
        "Enables the planner's use of nested-loop join plans.",
        User,
        "bool",
        None,
    ),
    p(
        "enable_seqscan",
        "Query Tuning / Planner Method Configuration",
        "Enables the planner's use of sequential-scan plans.",
        User,
        "bool",
        None,
    ),
    p(
        "hdb.allow_foreign_slots",
        "HeliosDB / Sharding",
        "Allows superuser sessions to read hidden or non-served shard slots.",
        Superuser,
        "bool",
        None,
    ),
    p(
        "hdb.expected_authority_epoch",
        "HeliosDB / Sharding",
        "Pins the session to an expected node authority epoch (0 disables).",
        User,
        "integer",
        None,
    ),
    p(
        "hdb.expected_shard_map_version",
        "HeliosDB / Sharding",
        "Pins the session to an expected shard map version (0 disables).",
        User,
        "integer",
        None,
    ),
    p(
        "hdb.reference_broadcast",
        "HeliosDB / Sharding",
        "Declares a superuser broadcast session permitted to write reference tables.",
        Superuser,
        "bool",
        None,
    ),
    p(
        "hdb_authority_epoch",
        "Preset Options",
        "Shows the current authority epoch of this node.",
        Internal,
        "integer",
        None,
    ),
    p(
        "hdb_capabilities",
        "Preset Options",
        "Shows the comma-separated capability tokens advertised by this node.",
        Internal,
        "string",
        None,
    ),
    p(
        "hdb_cluster_id",
        "Preset Options",
        "Shows the UUID of the cluster this node belongs to.",
        Internal,
        "string",
        None,
    ),
    p(
        "hdb_node_id",
        "Preset Options",
        "Shows the persistent UUID of this node.",
        Internal,
        "string",
        None,
    ),
    p(
        "hdb_role",
        "Preset Options",
        "Shows the current replication role of this node (primary, standby, standalone).",
        Internal,
        "string",
        None,
    ),
    p(
        "hdb_shard_id",
        "Preset Options",
        "Shows the shard identifier of this node (empty when unsharded).",
        Internal,
        "string",
        None,
    ),
    p(
        "hdb_shard_map_version",
        "Preset Options",
        "Shows the installed shard ownership map version (0 when unset).",
        Internal,
        "integer",
        None,
    ),
    p(
        "hdb_writable",
        "Preset Options",
        "Shows whether this node currently accepts client writes.",
        Internal,
        "bool",
        None,
    ),
    p(
        "helios.rebalance_memory_mb",
        "Query Tuning / Other",
        "Maximum memory in megabytes for edge-graph clustering during REBALANCE PARTITIONS (minimum 16).",
        User,
        "integer",
        Some("MB"),
    ),
    p(
        "helios.vector_nprobe",
        "Query Tuning / Other",
        "Overrides default top-nprobe centroid count when pruning PARTITION BY VECTOR tables (0 = table default).",
        User,
        "integer",
        None,
    ),
    p(
        "hnsw_ef_construction",
        "HeliosDB",
        "HNSW build-time candidate list size.",
        User,
        "integer",
        None,
    ),
    p(
        "hnsw_m",
        "HeliosDB",
        "HNSW maximum neighbours per node.",
        User,
        "integer",
        None,
    ),
    p(
        "idle_in_transaction_session_timeout",
        "Client Connection Defaults / Statement Behavior",
        "Sets the maximum allowed idle time between queries, when in a transaction.",
        User,
        "integer",
        Some("ms"),
    ),
    p(
        "idle_session_timeout",
        "Client Connection Defaults / Statement Behavior",
        "Sets the maximum allowed idle time between queries, when not in a transaction.",
        User,
        "integer",
        Some("ms"),
    ),
    p(
        "in_hot_standby",
        "Preset Options",
        "Shows whether hot standby is currently active.",
        Internal,
        "bool",
        None,
    ),
    p(
        "integer_datetimes",
        "Preset Options",
        "Shows whether datetimes are integer based.",
        Internal,
        "bool",
        None,
    ),
    p(
        "is_superuser",
        "Preset Options",
        "Shows whether the current user is a superuser.",
        Internal,
        "bool",
        None,
    ),
    p(
        "lc_collate",
        "Preset Options",
        "Shows the collation order locale.",
        Internal,
        "string",
        None,
    ),
    p(
        "lc_ctype",
        "Preset Options",
        "Shows the character classification and case conversion locale.",
        Internal,
        "string",
        None,
    ),
    p(
        "lc_messages",
        "Client Connection Defaults / Locale and Formatting",
        "Sets the language in which messages are displayed (always C here).",
        User,
        "string",
        None,
    ),
    p(
        "lc_monetary",
        "Client Connection Defaults / Locale and Formatting",
        "Sets the locale for formatting monetary amounts (always C here).",
        User,
        "string",
        None,
    ),
    p(
        "lc_numeric",
        "Client Connection Defaults / Locale and Formatting",
        "Sets the locale for formatting numbers (always C here).",
        User,
        "string",
        None,
    ),
    p(
        "lc_time",
        "Client Connection Defaults / Locale and Formatting",
        "Sets the locale for formatting date and time values (always C here).",
        User,
        "string",
        None,
    ),
    p(
        "lock_timeout",
        "Client Connection Defaults / Statement Behavior",
        "Sets the maximum allowed duration of any wait for a lock (0 = the server's bound).",
        User,
        "integer",
        Some("ms"),
    ),
    p(
        "max_connections",
        "Connections and Authentication / Connection Settings",
        "Sets the maximum number of concurrent connections.",
        Postmaster,
        "integer",
        None,
    ),
    p(
        "mv_auto_refresh",
        "HeliosDB",
        "Materialized-view background refresh switch.",
        Superuser,
        "bool",
        None,
    ),
    p(
        "mv_max_cpu_percent",
        "HeliosDB",
        "CPU budget of the materialized-view refresher.",
        Superuser,
        "integer",
        None,
    ),
    p(
        "null_ordering",
        "Query Tuning / Other",
        "Sets default NULL ordering ('postgres' or 'legacy').",
        User,
        "enum",
        None,
    ),
    p(
        "optimizer",
        "Query Tuning",
        "Enables the cost-based optimizer.",
        User,
        "bool",
        None,
    ),
    p(
        "partition_hash_mode",
        "Query Tuning / Other",
        "Sets hash function for new HASH-partitioned tables ('helios_v1' or 'postgres').",
        User,
        "enum",
        None,
    ),
    p(
        "plpgsql.trace",
        "Developer Options",
        "Traces PL/pgSQL and trigger execution ('off', 'calls', or 'all').",
        User,
        "enum",
        None,
    ),
    p(
        "query_timeout",
        "Client Connection Defaults / Statement Behavior",
        "Sets the maximum allowed duration of any statement (alias of statement_timeout).",
        User,
        "integer",
        Some("ms"),
    ),
    p(
        "replication.max_standby_lag",
        "Replication",
        "Maximum standby lag before readiness probes report the standby lagging.",
        Sighup,
        "string",
        None,
    ),
    p(
        "replication.min_acks",
        "Replication",
        "Minimum number of standbys that must acknowledge a synchronous commit.",
        Sighup,
        "integer",
        None,
    ),
    p(
        "replication.on_unrecoverable",
        "Replication",
        "Standby behavior on an unrecoverable replication refusal ('stay-up' or 'exit').",
        Sighup,
        "enum",
        None,
    ),
    p(
        "replication.sync_mode",
        "Replication",
        "Synchronous replication mode ('async', 'semi-sync', or 'sync').",
        Sighup,
        "enum",
        None,
    ),
    p(
        "replication.sync_timeout_action",
        "Replication",
        "Action when synchronous replication times out ('warn' or 'fail').",
        Sighup,
        "enum",
        None,
    ),
    p(
        "replication.sync_timeout_ms",
        "Replication",
        "Maximum wait time for standby acknowledgements on a synchronous commit.",
        Sighup,
        "integer",
        Some("ms"),
    ),
    p(
        "row_security",
        "Client Connection Defaults / Statement Behavior",
        "Enables row security; off makes a query that a policy would filter fail instead.",
        User,
        "bool",
        None,
    ),
    p(
        "search_path",
        "Client Connection Defaults / Statement Behavior",
        "Sets the schema search order for names that are not schema-qualified.",
        User,
        "string",
        None,
    ),
    p(
        "server_encoding",
        "Preset Options",
        "Shows the server (database) character set encoding.",
        Internal,
        "string",
        None,
    ),
    p(
        "server_version",
        "Preset Options",
        "Shows the server version.",
        Internal,
        "string",
        None,
    ),
    p(
        "server_version_num",
        "Preset Options",
        "Shows the server version as an integer.",
        Internal,
        "integer",
        None,
    ),
    p(
        "session_authorization",
        "Preset Options",
        "Shows the session user name.",
        Internal,
        "string",
        None,
    ),
    p(
        "shared_buffers",
        "Resource Usage / Memory",
        "Sets the number of shared memory buffers used by the server.",
        Postmaster,
        "integer",
        Some("kB"),
    ),
    p(
        "smfi_bulk_load_threshold",
        "HeliosDB",
        "Row count above which SMFI treats an insert as a bulk load.",
        Superuser,
        "integer",
        None,
    ),
    p(
        "smfi_delta_threshold",
        "HeliosDB",
        "SMFI delta size that triggers a merge.",
        Superuser,
        "integer",
        None,
    ),
    p(
        "smfi_enabled",
        "HeliosDB",
        "Self-maintaining filter index switch.",
        Superuser,
        "bool",
        None,
    ),
    p(
        "smfi_max_cpu_percent",
        "HeliosDB",
        "CPU budget of the SMFI maintainer.",
        Superuser,
        "integer",
        None,
    ),
    p(
        "smfi_max_workers",
        "HeliosDB",
        "Worker count of the SMFI maintainer.",
        Superuser,
        "integer",
        None,
    ),
    p(
        "smfi_parallel_enabled",
        "HeliosDB",
        "SMFI parallel maintenance switch.",
        Superuser,
        "bool",
        None,
    ),
    p(
        "smfi_parallel_threshold",
        "HeliosDB",
        "Row count above which SMFI maintains in parallel.",
        Superuser,
        "integer",
        None,
    ),
    p(
        "smfi_tracking_enabled",
        "HeliosDB",
        "SMFI change tracking switch.",
        Superuser,
        "bool",
        None,
    ),
    p(
        "sql_dialect",
        "Client Connection Defaults / Other Defaults",
        "SQL parser dialect for ambiguous operators like '?' ('polyglot', 'postgres', 'mysql', or 'sqlite').",
        User,
        "enum",
        None,
    ),
    p(
        "standard_conforming_strings",
        "Version and Platform Compatibility",
        "Causes '...' strings to treat backslashes literally.",
        Internal,
        "bool",
        None,
    ),
    p(
        "statement_timeout",
        "Client Connection Defaults / Statement Behavior",
        "Sets the maximum allowed duration of any statement.",
        User,
        "integer",
        Some("ms"),
    ),
    p(
        "time_travel_enabled",
        "HeliosDB",
        "Version-history retention switch.",
        Superuser,
        "bool",
        None,
    ),
    p(
        "timezone",
        "Client Connection Defaults / Locale and Formatting",
        "Sets the time zone for displaying and interpreting time stamps (always UTC here).",
        User,
        "string",
        None,
    ),
    p(
        "transaction_isolation",
        "Client Connection Defaults / Statement Behavior",
        "Sets the current transaction's isolation level.",
        User,
        "enum",
        None,
    ),
    p(
        "transaction_read_only",
        "Client Connection Defaults / Statement Behavior",
        "Sets the current transaction's read-only status.",
        User,
        "bool",
        None,
    ),
    p(
        "vector_index_type",
        "HeliosDB",
        "Default vector index type.",
        User,
        "enum",
        None,
    ),
    p(
        "work_mem",
        "Resource Usage / Memory",
        "Sets the maximum memory to be used for query workspaces.",
        User,
        "integer",
        Some("kB"),
    ),
];

/// Server-level parameters that are stored and shown but that no engine code
/// reads. `pg_settings.short_desc` and `SHOW ALL` say so instead of implying an
/// effect.
pub fn has_no_effect(name: &str) -> bool {
    matches!(
        name,
        "shared_buffers"
            | "compression_level"
            | "default_compression"
            | "time_travel_enabled"
            | "mv_auto_refresh"
            | "mv_max_cpu_percent"
            | "smfi_enabled"
            | "smfi_tracking_enabled"
            | "smfi_bulk_load_threshold"
            | "smfi_parallel_enabled"
            | "smfi_max_cpu_percent"
            | "smfi_delta_threshold"
            | "smfi_parallel_threshold"
            | "smfi_max_workers"
            | "hnsw_ef_construction"
            | "hnsw_m"
            | "vector_index_type"
            | "work_mem"
            | "enable_hashjoin"
            | "enable_indexscan"
            | "enable_mergejoin"
            | "enable_nestloop"
            | "enable_seqscan"
    )
}

/// The definition of `name`, if this server knows it.
pub fn find(name: &str) -> Option<&'static ParamDef> {
    PARAMS
        .binary_search_by(|def| def.name.cmp(name))
        .ok()
        .and_then(|i| PARAMS.get(i))
}

/// The spelling PostgreSQL prints for `name` in `SHOW ALL` and
/// `pg_settings.name`. Parameter names are case-insensitive for `SET`, `SHOW`
/// and `current_setting()`, and the registry is keyed in lower case, but
/// PostgreSQL lists three of them in mixed case, and a client that reads
/// `SHOW ALL` or `pg_settings` (a proxy tracking session state, a driver
/// reading `pg_settings WHERE name = 'TimeZone'`) compares the name as written.
pub fn display_name(name: &str) -> &str {
    match name {
        "datestyle" => "DateStyle",
        "intervalstyle" => "IntervalStyle",
        "timezone" => "TimeZone",
        other => other,
    }
}

/// The description shown by `SHOW ALL` and `pg_settings.short_desc`.
pub fn description(def: &ParamDef) -> String {
    if has_no_effect(def.name) {
        format!("{}{NO_EFFECT}", def.short_desc)
    } else {
        def.short_desc.to_string()
    }
}

/// Answers that do not depend on any session or server state: the version,
/// the encodings, the locale and the other compatibility names whose value this
/// engine does not vary. These win over a session `SET` of the same name, which
/// is accepted and shadowed (reporting the shadow as though it were in force
/// would be a lie).
pub fn fixed_value(name: &str) -> Option<String> {
    let value = match name {
        "server_version" => return Some(pg_server_version_string()),
        "server_version_num" => PG_COMPAT_VERSION_NUM,
        "server_encoding" | "client_encoding" => "UTF8",
        "lc_collate" | "lc_ctype" | "lc_messages" | "lc_monetary" | "lc_numeric" | "lc_time" => "C",
        "datestyle" => "ISO, MDY",
        "timezone" => "UTC",
        "standard_conforming_strings" | "integer_datetimes" | "is_superuser" => "on",
        "in_hot_standby" => return Some(on_off(crate::standby_posture::in_recovery(None))),
        _ => return None,
    };
    Some(value.to_string())
}

fn on_off(on: bool) -> String {
    if on { "on" } else { "off" }.to_string()
}

// ---------------------------------------------------------------------------
// Server-level values, by storage-engine instance
// ---------------------------------------------------------------------------

type ServerMap = RwLock<HashMap<u64, Weak<RwLock<HashMap<String, super::settings::SettingValue>>>>>;

fn server_map() -> &'static ServerMap {
    static MAP: OnceLock<ServerMap> = OnceLock::new();
    MAP.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Publish the handle's server-level registry for the engine `instance`, so the
/// storage-less evaluator (`current_setting`) and the system views read the
/// value `SHOW` reads. Held weakly: a closed database leaves nothing behind but
/// a dead entry, pruned on the next publish.
pub fn publish_server_settings(instance: u64, settings: &SessionSettings) {
    if let Ok(mut map) = server_map().write() {
        map.retain(|_, weak| weak.strong_count() > 0);
        map.insert(instance, settings.downgrade());
    }
}

type StorageEngineMap = RwLock<HashMap<u64, Weak<crate::storage::StorageEngine>>>;

fn storage_engine_map() -> &'static StorageEngineMap {
    static MAP: OnceLock<StorageEngineMap> = OnceLock::new();
    MAP.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Publish `engine` weakly by `instance_id` so `SHOW hdb_*`, `pg_settings`, and
/// `current_setting('hdb_*')` read live node identity even outside `EngineScope`.
pub fn publish_storage_engine(instance: u64, engine: &std::sync::Arc<crate::storage::StorageEngine>) {
    if let Ok(mut map) = storage_engine_map().write() {
        map.retain(|_, weak| weak.strong_count() > 0);
        map.insert(instance, std::sync::Arc::downgrade(engine));
    }
}

fn thread_storage_engine() -> Option<std::sync::Arc<crate::storage::StorageEngine>> {
    if let Some(eng) = crate::sql::sequences::current_engine() {
        return Some(eng);
    }
    let instance = crate::session_scoped_state_tls().map(|state| state.engine_instance())?;
    storage_engine_map()
        .read()
        .ok()
        .and_then(|map| map.get(&instance).and_then(Weak::upgrade))
}

type RuntimeConfigMap = RwLock<HashMap<u64, Weak<crate::runtime_config::RuntimeConfig>>>;

fn runtime_config_map() -> &'static RuntimeConfigMap {
    static MAP: OnceLock<RuntimeConfigMap> = OnceLock::new();
    MAP.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Publish the handle's [`crate::runtime_config::RuntimeConfig`] weakly by
/// storage-engine instance so `pg_settings`, `SHOW`, and `current_setting()`
/// report live reloadable server settings.
pub fn publish_runtime_config(instance: u64, runtime_config: &std::sync::Arc<crate::runtime_config::RuntimeConfig>) {
    if let Ok(mut map) = runtime_config_map().write() {
        map.retain(|_, weak| weak.strong_count() > 0);
        map.insert(instance, std::sync::Arc::downgrade(runtime_config));
    }
}

fn thread_runtime_config() -> Option<std::sync::Arc<crate::runtime_config::RuntimeConfig>> {
    let instance = crate::session_scoped_state_tls().map(|state| state.engine_instance())?;
    #[cfg(feature = "ha-tier1")]
    if let Some(host) = crate::replication::online_ops::host_for_instance(instance) {
        if let Some(rc) = host.runtime_config() {
            return Some(rc);
        }
    }
    runtime_config_map()
        .read()
        .ok()
        .and_then(|map| map.get(&instance).and_then(Weak::upgrade))
}

/// Format one of the reloadable `[replication]` parameters from `config`.
pub fn replication_param_from_config(config: &crate::Config, name: &str) -> Option<String> {
    let repl = &config.replication;
    match name {
        "replication.max_standby_lag" => Some(repl.max_standby_lag.clone()),
        "replication.min_acks" => Some(repl.min_acks.to_string()),
        "replication.on_unrecoverable" => Some(repl.on_unrecoverable.clone()),
        "replication.sync_mode" => Some(repl.sync_mode.clone()),
        "replication.sync_timeout_action" => Some(repl.sync_timeout_action.clone()),
        "replication.sync_timeout_ms" => Some(repl.sync_timeout_ms.to_string()),
        _ => None,
    }
}

/// The server-level value of `name` for the engine the calling statement runs
/// on, else the registry default.
fn server_value(name: &str) -> Option<super::settings::SettingValue> {
    let instance = crate::session_scoped_state_tls().map(|state| state.engine_instance());
    if let Some(instance) = instance {
        let strong = server_map()
            .read()
            .ok()
            .and_then(|map| map.get(&instance).and_then(Weak::upgrade));
        if let Some(strong) = strong {
            if let Some(value) = strong.read().ok().and_then(|m| m.get(name).cloned()) {
                return Some(value);
            }
        }
    }
    default_value(name)
}

/// Was `name` changed from its default for the calling statement (`pg_settings.source`)?
fn source_of(name: &str) -> &'static str {
    if name.starts_with("replication.") {
        if let Some(rc) = thread_runtime_config() {
            return rc.source_of(name).as_str();
        }
        return "default";
    }
    if is_user_settable(name) && crate::session_guc_tls(name).is_some() {
        return "session";
    }
    if is_server_level(name) {
        if let (Some(now), Some(default)) = (server_value(name), default_value(name)) {
            if now != default {
                return "override";
            }
        }
    }
    "default"
}

fn pending_restart_of(name: &str) -> bool {
    if name.starts_with("replication.") {
        if let Some(rc) = thread_runtime_config() {
            return rc.pending_restart(name);
        }
    }
    false
}

/// THE value of `name` for the statement running on this thread, rendered the
/// way `SHOW` prints it. `None`: not a parameter this server knows.
///
/// The engine's embedded `SHOW`, `SHOW ALL`, `pg_settings` and
/// `current_setting()` all read through here.
pub fn current_value(name: &str) -> Option<String> {
    if let Some(fixed) = fixed_value(name) {
        return Some(fixed);
    }
    match name {
        "transaction_isolation" => {
            return Some(
                crate::session_scoped_state_tls()
                    .map(|state| state.transaction_isolation_pg().to_string())
                    .unwrap_or_else(|| "read committed".to_string()),
            )
        }
        "default_transaction_isolation" => {
            return Some(
                crate::session_scoped_state_tls()
                    .map(|state| state.default_transaction_isolation_pg().to_string())
                    .unwrap_or_else(|| "read committed".to_string()),
            )
        }
        "transaction_read_only" => {
            let forced = crate::standby_posture::in_recovery(None) || crate::standby_posture::is_fenced();
            let session_ro = crate::session_scoped_state_tls().is_some_and(|state| state.transaction_read_only());
            return Some(on_off(forced || session_ro));
        }
        "default_transaction_read_only" => {
            let forced = crate::standby_posture::in_recovery(None) || crate::standby_posture::is_fenced();
            let session_ro =
                crate::session_scoped_state_tls().is_some_and(|state| state.default_transaction_read_only());
            return Some(on_off(forced || session_ro));
        }
        "application_name" => {
            return Some(
                crate::session_scoped_state_tls()
                    .map(|state| state.application_name())
                    .unwrap_or_default(),
            )
        }
        "sql_dialect" => return Some(sql_dialect_name().to_string()),
        "session_authorization" => return Some(crate::privileges::access::session_user_name()),
        "search_path" => {
            let mut path = crate::session_search_path_tls();
            return Some(if path.is_empty() {
                "\"$user\", public".to_string()
            } else {
                if !path.iter().any(|schema| schema == "public") {
                    path.push("public".to_string());
                }
                path.join(", ")
            });
        }
        _ => {}
    }
    if name.starts_with("hdb_") {
        if let Some(eng) = thread_storage_engine() {
            if let Some(val) = crate::shard::pins::read_only_param_value(&eng, name) {
                return Some(val);
            }
        }
        if let Some(def) = crate::shard::pins::read_only_param_default(name) {
            return Some(def);
        }
    }
    if name.starts_with("replication.") {
        if let Some(rc) = thread_runtime_config() {
            let live = rc.live();
            if let Some(val) = replication_param_from_config(&live, name) {
                return Some(val);
            }
        }
        return replication_param_from_config(&crate::Config::default(), name);
    }
    // What the verified token of an HTTP request says. A value the session set
    // under the same name never stands in for it.
    if let Some(claim) = name.strip_prefix("request.jwt.") {
        if let Some(user) = crate::privileges::request::token_user() {
            return user.setting(claim);
        }
    }
    if is_user_settable(name) {
        return crate::session_guc_tls(name)
            .or_else(|| default_value(name))
            .as_ref()
            .map(render_value);
    }
    if is_server_level(name) || super::settings::is_registered(name) {
        return server_value(name).as_ref().map(render_value);
    }
    if name.contains('.') && !name.starts_with("hdb.") {
        return crate::session_guc_tls(name).as_ref().map(render_value);
    }
    None
}

/// Is row security on for the statement running on this thread (default on)?
pub fn row_security_enabled() -> bool {
    crate::session_guc_tls("row_security")
        .and_then(|value| value.as_bool())
        .unwrap_or(true)
}

/// Active hash mode for newly created HASH-partitioned tables (default `HeliosV1`).
pub fn partition_hash_mode() -> crate::sql::partition::PartitionHashMode {
    crate::session_guc_tls("partition_hash_mode")
        .and_then(|value| crate::sql::partition::PartitionHashMode::parse(&value.as_string()))
        .unwrap_or(crate::sql::partition::PartitionHashMode::HeliosV1)
}

/// Optional session override for `PARTITION BY VECTOR` centroid `nprobe`.
pub fn vector_nprobe() -> Option<usize> {
    let raw = crate::session_guc_tls("helios.vector_nprobe")?;
    let s = raw.as_string();
    let trimmed = s.trim();
    if trimmed.is_empty() || trimmed == "0" || trimmed.eq_ignore_ascii_case("default") {
        return None;
    }
    trimmed.parse::<usize>().ok().filter(|&n| n >= 1)
}

/// Session memory cap (in MiB) for `ALTER TABLE ... REBALANCE PARTITIONS` (default 1024, min 16).
pub fn rebalance_memory_mb() -> usize {
    let Some(raw) = crate::session_guc_tls("helios.rebalance_memory_mb") else {
        return 1024;
    };
    match raw {
        super::settings::SettingValue::Integer(v) if v >= 16 => usize::try_from(v).unwrap_or(usize::MAX),
        super::settings::SettingValue::String(s) => {
            let t = s.trim();
            if t.eq_ignore_ascii_case("default") {
                1024
            } else {
                t.parse::<usize>().ok().filter(|&v| v >= 16).unwrap_or(1024)
            }
        }
        _ => 1024,
    }
}

/// Are routine bodies checked at `CREATE FUNCTION` / `CREATE PROCEDURE` for
/// the statement running on this thread (default on)?
pub fn check_function_bodies_enabled() -> bool {
    crate::session_guc_tls("check_function_bodies")
        .and_then(|value| value.as_bool())
        .unwrap_or(true)
}

/// True when default NULL ordering follows PostgreSQL rules (`NULLS LAST` for
/// `ASC`, `NULLS FIRST` for `DESC`). MySQL wire sessions always use the MySQL
/// rule (`false`) unless explicit `NULLS FIRST` / `NULLS LAST` is specified.
pub fn null_ordering_is_postgres() -> bool {
    if let Some(state) = crate::session_scoped_state_tls() {
        if state.is_mysql_wire() {
            return false;
        }
        if let Some(pg) = state.null_ordering_is_postgres() {
            return pg;
        }
    }
    static DEFAULT_IS_PG: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *DEFAULT_IS_PG
        .get_or_init(|| !default_value("null_ordering").is_some_and(|v| v.as_string().eq_ignore_ascii_case("legacy")))
}

/// Active SQL dialect name (`"postgres"`, `"mysql"`, `"sqlite"`, or `"polyglot"`).
pub fn sql_dialect_name() -> &'static str {
    if let Some(state) = crate::session_scoped_state_tls() {
        if let Some(over) = state.sql_dialect_override() {
            return over;
        }
        if state.is_mysql_wire() {
            return "mysql";
        }
        if state.is_postgres_wire() {
            return "postgres";
        }
    }
    if let Some(val) = crate::session_guc_tls("sql_dialect") {
        let s = val.as_string();
        if s.eq_ignore_ascii_case("postgres") {
            return "postgres";
        }
        if s.eq_ignore_ascii_case("mysql") {
            return "mysql";
        }
        if s.eq_ignore_ascii_case("sqlite") {
            return "sqlite";
        }
        return "polyglot";
    }
    "polyglot"
}

/// True when the active session dialect treats standalone `?` as a PostgreSQL
/// operator (default on PG wire or when `SET sql_dialect = 'postgres'`).
#[inline]
pub fn sql_dialect_is_postgres() -> bool {
    sql_dialect_name() == "postgres"
}

/// `SHOW ALL`: `(name, setting, description)` for every known parameter, with
/// the value resolved by `value_of` (the engine passes [`current_value`]; the
/// PostgreSQL listener passes its per-connection resolver so `SHOW ALL` and
/// `SHOW <name>` cannot disagree on the wire).
pub fn show_all_rows(mut value_of: impl FnMut(&str) -> Option<String>) -> Vec<(String, String, String)> {
    PARAMS
        .iter()
        .map(|def| {
            (
                display_name(def.name).to_string(),
                value_of(def.name).unwrap_or_default(),
                description(def),
            )
        })
        .collect()
}

/// The `pg_settings` column names, in PostgreSQL's order.
pub const PG_SETTINGS_COLUMNS: &[&str] = &[
    "name",
    "setting",
    "unit",
    "category",
    "short_desc",
    "context",
    "vartype",
    "source",
    "min_val",
    "max_val",
    "enumvals",
    "boot_val",
    "reset_val",
    "sourcefile",
    "pending_restart",
];

/// One `pg_settings` row per known parameter, every column a string except
/// `pending_restart` (bool) and the NULL ones, as `crate::Value`s.
pub fn pg_settings_rows() -> Vec<Vec<crate::Value>> {
    use crate::Value;
    let text = |s: &str| Value::String(s.to_string());
    let opt = |s: Option<&str>| s.map_or(Value::Null, |s| Value::String(s.to_string()));
    PARAMS
        .iter()
        .map(|def| {
            let setting = current_value(def.name).unwrap_or_default();
            let boot = fixed_value(def.name)
                .or_else(|| default_value(def.name).as_ref().map(render_value))
                .or_else(|| replication_param_from_config(&crate::Config::default(), def.name))
                .unwrap_or_else(|| setting.clone());
            vec![
                text(display_name(def.name)),
                Value::String(setting),
                opt(def.unit),
                text(def.category),
                Value::String(description(def)),
                text(def.context.as_str()),
                text(def.vartype),
                text(source_of(def.name)),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::String(boot.clone()),
                Value::String(boot),
                Value::Null,
                Value::Boolean(pending_restart_of(def.name)),
            ]
        })
        .collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn params_are_sorted_and_unique() {
        for pair in PARAMS.windows(2) {
            assert!(pair[0].name < pair[1].name, "{} / {}", pair[0].name, pair[1].name);
        }
    }

    #[test]
    fn every_registered_parameter_is_listed() {
        for name in super::super::settings::REGISTERED_PARAMETERS {
            assert!(find(name).is_some(), "{name} is registered but not in PARAMS");
            assert!(current_value(name).is_some(), "{name} has no value");
        }
        for def in PARAMS {
            assert!(current_value(def.name).is_some(), "{} has no value", def.name);
        }
    }

    #[test]
    fn server_version_is_one_string() {
        assert_eq!(current_value("server_version"), Some(pg_server_version_string()));
        assert!(pg_version_function_string().contains(&pg_server_version_string()));
        assert!(pg_version_function_string().contains(env!("CARGO_PKG_VERSION")));
        assert!(pg_server_version_string().contains("PG Wire Protocol v3.0"));
        assert!(!pg_version_function_string().contains("PostgreSQL 16"));
        assert!(!pg_version_function_string().contains("4.42.2"));
        assert_eq!(current_value("server_version_num").as_deref(), Some("180000"));
        assert!(pg_server_version_string().starts_with(PG_COMPAT_VERSION));
    }

    #[test]
    fn listed_names_use_the_postgresql_spelling() {
        let shown: Vec<String> = show_all_rows(current_value)
            .into_iter()
            .map(|(name, _, _)| name)
            .collect();
        let listed: Vec<String> = pg_settings_rows()
            .into_iter()
            .map(|row| match &row[0] {
                crate::Value::String(name) => name.clone(),
                other => panic!("pg_settings.name is {other:?}"),
            })
            .collect();
        assert_eq!(shown, listed, "SHOW ALL and pg_settings list the same names");
        for name in ["DateStyle", "TimeZone"] {
            assert!(shown.iter().any(|n| n == name), "{name} missing from SHOW ALL");
        }
        for name in ["datestyle", "timezone"] {
            assert!(!shown.iter().any(|n| n == name), "{name} listed in lower case");
        }
        for name in &shown {
            if !matches!(name.as_str(), "DateStyle" | "TimeZone") {
                assert_eq!(*name, name.to_ascii_lowercase(), "{name} is not lower case");
            }
        }
        // The lookup key stays lower case.
        assert!(find("datestyle").is_some() && find("timezone").is_some());
        assert_eq!(current_value("timezone").as_deref(), Some("UTC"));
    }

    #[test]
    fn row_security_defaults_on() {
        assert_eq!(current_value("row_security").as_deref(), Some("on"));
        assert!(row_security_enabled());
    }
}
