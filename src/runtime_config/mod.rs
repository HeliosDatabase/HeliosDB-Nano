//! Configuration of a running server: `heliosdb.auto.conf`, `ALTER SYSTEM`
//! and reload.
//!
//! The effective configuration is built from layers, lowest first:
//!
//! 1. the defaults of [`Config`],
//! 2. the config file (`--config`),
//! 3. `heliosdb.auto.conf` in the data directory, written only by
//!    `ALTER SYSTEM` (the same TOML keys as the config file),
//! 4. the command line.
//!
//! [`RuntimeConfig`] keeps the layers of one database handle. A reload
//! (`SELECT pg_reload_conf()`, `RELOAD CONFIG`, SIGHUP) re-reads layers 2 and 3,
//! validates the result as a whole before anything changes, then makes the
//! reloadable keys ([`RELOADABLE_KEYS`]) take effect and records every other
//! changed key as pending a restart. The command-line layer is what the
//! handle's starting configuration differs in from layers 1-3; it keeps winning
//! after a reload.

use crate::config::{Config, ConfigWarningKind};
use crate::sql::params::ParamContext;
use crate::{Error, Result};
use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

mod engine;
pub mod statement;

/// The file `ALTER SYSTEM` writes, inside the data directory.
pub const AUTO_CONF_FILE: &str = "heliosdb.auto.conf";

/// The first lines of every `heliosdb.auto.conf`.
const AUTO_CONF_HEADER: &str = "# Written by ALTER SYSTEM. Edit with ALTER SYSTEM SET / RESET, not by hand.\n\
                                # Read after the config file and before the command line.\n";

/// Keys a reload makes take effect on the running server. Every other key
/// needs a restart (`pg_settings.context = 'postmaster'`). Sorted.
pub const RELOADABLE_KEYS: &[&str] = &[
    "ai.default_chat",
    "ai.default_embedding",
    "performance.query_timeout_secs",
    "replication.max_standby_lag",
    "replication.min_acks",
    "replication.on_unrecoverable",
    "replication.sync_mode",
    "replication.sync_timeout_action",
    "replication.sync_timeout_ms",
    "shard.move_copy_rate",
    "shard.rebalance_imbalance_percent",
    "shard.rebalance_interval_secs",
    "shard.rebalance_max_batch_slots",
    "shard.rebalance_metric",
    "shard.rebalancer_enabled",
    "shard.verify_write_groups",
    "storage.query_timeout_ms",
    "storage.slow_query_threshold_ms",
    "storage.statement_timeout_ms",
];

/// The `heliosdb.auto.conf` of a data directory.
pub fn auto_conf_path(data_dir: &Path) -> PathBuf {
    data_dir.join(AUTO_CONF_FILE)
}

/// `pg_settings.context` of a config-file key.
pub fn key_context(key: &str) -> ParamContext {
    if RELOADABLE_KEYS.binary_search(&key).is_ok() || key.starts_with("ai.provider.") {
        ParamContext::Sighup
    } else {
        ParamContext::Postmaster
    }
}

/// Where the effective value of a key comes from (`pg_settings.source`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeySource {
    Default,
    ConfigFile,
    AlterSystem,
    CommandLine,
}

impl KeySource {
    /// The `pg_settings.source` spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            KeySource::Default => "default",
            KeySource::ConfigFile => "configuration file",
            KeySource::AlterSystem => "ALTER SYSTEM",
            KeySource::CommandLine => "command line",
        }
    }
}

// ---------------------------------------------------------------------------
// TOML tables addressed by dotted key
// ---------------------------------------------------------------------------

/// Every leaf of `table` by dotted path (`server.port`,
/// `replication.physical.cascade`). Arrays are leaves.
pub fn flatten(table: &toml::Table) -> BTreeMap<String, toml::Value> {
    fn walk(prefix: &str, table: &toml::Table, out: &mut BTreeMap<String, toml::Value>) {
        for (key, value) in table {
            let path = if prefix.is_empty() {
                key.clone()
            } else {
                format!("{prefix}.{key}")
            };
            match value {
                toml::Value::Table(inner) => walk(&path, inner, out),
                leaf => {
                    out.insert(path, leaf.clone());
                }
            }
        }
    }
    let mut out = BTreeMap::new();
    walk("", table, &mut out);
    out
}

/// Set `path` in `table`, creating the tables on the way.
pub fn set_path(table: &mut toml::Table, path: &str, value: toml::Value) -> Result<()> {
    let mut segments: Vec<&str> = path.split('.').collect();
    let Some(last) = segments.pop() else {
        return Err(Error::config("empty configuration key"));
    };
    let mut level = table;
    for segment in segments {
        let entry = level
            .entry(segment.to_string())
            .or_insert_with(|| toml::Value::Table(toml::Table::new()));
        level = match entry {
            toml::Value::Table(inner) => inner,
            _ => {
                return Err(Error::config(format!(
                    "`{segment}` in `{path}` is a value, not a section"
                )))
            }
        };
    }
    level.insert(last.to_string(), value);
    Ok(())
}

/// Remove `path` from `table` and every table it leaves empty. Whether it was
/// there.
pub fn remove_path(table: &mut toml::Table, path: &str) -> bool {
    fn remove(table: &mut toml::Table, segments: &[&str]) -> bool {
        match segments {
            [] => false,
            [last] => table.remove(*last).is_some(),
            [first, rest @ ..] => {
                let Some(toml::Value::Table(inner)) = table.get_mut(*first) else {
                    return false;
                };
                let removed = remove(inner, rest);
                if inner.is_empty() {
                    table.remove(*first);
                }
                removed
            }
        }
    }
    let segments: Vec<&str> = path.split('.').collect();
    remove(table, &segments)
}

/// `top` laid over `base`: tables merge key by key, anything else replaces.
pub fn overlay(base: &mut toml::Table, top: &toml::Table) {
    for (key, value) in top {
        match (base.get_mut(key), value) {
            (Some(toml::Value::Table(below)), toml::Value::Table(above)) => overlay(below, above),
            _ => {
                base.insert(key.clone(), value.clone());
            }
        }
    }
}

fn parse_table(text: &str, origin: &Path) -> Result<toml::Table> {
    text.parse::<toml::Table>()
        .map_err(|e| Error::config(format!("{}: {e}", origin.display())))
}

fn to_text(table: &toml::Table) -> Result<String> {
    toml::to_string(table).map_err(|e| Error::config(format!("Failed to serialize config: {e}")))
}

// ---------------------------------------------------------------------------
// heliosdb.auto.conf
// ---------------------------------------------------------------------------

/// The keys of `path`; an absent file has none.
pub fn read_auto_conf(path: &Path) -> Result<toml::Table> {
    match std::fs::read_to_string(path) {
        Ok(text) => parse_table(&text, path),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(toml::Table::new()),
        Err(e) => Err(Error::config(format!("{}: {e}", path.display()))),
    }
}

/// Replace `path` with `table` atomically: a temporary file beside it is
/// written and synced, renamed over it, and the directory synced. An empty
/// table removes the file.
pub fn write_auto_conf(path: &Path, table: &toml::Table) -> Result<()> {
    use std::io::Write;
    let io = |e: std::io::Error| Error::config(format!("{}: {e}", path.display()));
    if table.is_empty() {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(io(e)),
        }
    } else {
        let mut tmp_name = path.as_os_str().to_owned();
        tmp_name.push(".tmp");
        let tmp = PathBuf::from(tmp_name);
        let body = format!("{AUTO_CONF_HEADER}{}", to_text(table)?);
        {
            let mut file = std::fs::File::create(&tmp).map_err(io)?;
            file.write_all(body.as_bytes()).map_err(io)?;
            file.sync_all().map_err(io)?;
        }
        std::fs::rename(&tmp, path).map_err(io)?;
    }
    // The rename (or the removal) is durable once the directory is synced.
    #[cfg(unix)]
    {
        if let Some(dir) = path.parent() {
            if let Ok(handle) = std::fs::File::open(dir) {
                handle.sync_all().map_err(io)?;
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Composing and validating the layers
// ---------------------------------------------------------------------------

/// The text of the config file with `auto` laid over it, for the loader at
/// start-up. The file text is checked on its own first, so a syntax error
/// names its line in the file.
pub fn compose_startup_text(file_text: Option<&str>, auto: &toml::Table, file: Option<&Path>) -> Result<String> {
    if auto.is_empty() {
        return Ok(file_text.unwrap_or_default().to_string());
    }
    let mut base = match file_text {
        Some(text) => parse_table(text, file.unwrap_or_else(|| Path::new("config file")))?,
        None => toml::Table::new(),
    };
    overlay(&mut base, auto);
    to_text(&base)
}

/// The error for a parameter name the loader does not know. A
/// `QueryExecution` error, so the PostgreSQL handler maps it to 42704 through
/// its `unrecognized configuration parameter` prefix.
fn unrecognized(key: &str) -> Error {
    Error::query_execution(format!("unrecognized configuration parameter \"{key}\""))
}

/// The SQLSTATE-bearing prefix of an `ALTER SYSTEM` refused for a transaction
/// block (25001, mapped by the PostgreSQL handler).
pub const IN_TRANSACTION_BLOCK_MARKER: &str = "cannot run inside a transaction block";

/// Load the layered table as a [`Config`] the way a start-up load does,
/// refusing unknown keys in `must_know` (the keys an `ALTER SYSTEM` is about
/// to write). No cross-section validation ([`Config::validate`]).
fn load_unvalidated(table: &toml::Table, must_know: &[&str]) -> Result<Config> {
    let text = to_text(table)?;
    let (config, warnings) = Config::load_report(&text)?;
    for warning in &warnings {
        let unknown = matches!(
            warning.kind,
            ConfigWarningKind::UnknownKey | ConfigWarningKind::UnknownSection
        );
        if unknown
            && must_know
                .iter()
                .any(|key| *key == warning.path || key.starts_with(&format!("{}.", warning.path)))
        {
            return Err(unrecognized(&warning.path));
        }
    }
    Ok(config)
}

/// [`load_unvalidated`], then anything [`Config::validate`] refuses.
fn load_checked(table: &toml::Table, must_know: &[&str]) -> Result<Config> {
    let config = load_unvalidated(table, must_know)?;
    config.validate()?;
    Ok(config)
}

/// The leaves of `effective` that differ from `layered`: what the command line
/// set over the files.
fn command_line_layer(effective: &Config, layered: &Config) -> toml::Table {
    let (Ok(toml::Value::Table(now)), Ok(toml::Value::Table(files))) =
        (toml::Value::try_from(effective), toml::Value::try_from(layered))
    else {
        return toml::Table::new();
    };
    let files = flatten(&files);
    let mut layer = toml::Table::new();
    for (path, value) in flatten(&now) {
        if files.get(&path) != Some(&value) {
            // A path that cannot be set is one the serializer would not emit.
            let _ = set_path(&mut layer, &path, value);
        }
    }
    layer
}

/// What one reload did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReloadReport {
    /// Reloadable keys whose value changed and now applies: `(key, old, new)`.
    pub applied: Vec<(String, String, String)>,
    /// Keys whose value changed and that need a restart.
    pub pending_restart: Vec<String>,
}

/// The configuration layers of one database handle.
pub struct RuntimeConfig {
    /// The config file, when the server was started with one.
    config_file: RwLock<Option<PathBuf>>,
    /// The `heliosdb.auto.conf` path; `None` for an in-memory database.
    auto_conf: Option<PathBuf>,
    /// The command-line layer (see the module docs).
    command_line: RwLock<toml::Table>,
    /// The configuration in effect for the reloadable keys.
    live: RwLock<Arc<Config>>,
    /// The configuration the files now describe (applied or pending).
    described: RwLock<Arc<Config>>,
    /// Keys changed in the files since start-up that wait for a restart.
    pending: RwLock<BTreeSet<String>>,
    /// Serialises `ALTER SYSTEM` and reload.
    write_lock: Mutex<()>,
    /// [`Self::default_statement_timeout_ms`] of `live`, read per statement
    /// without a lock; [`UNSET`] for none.
    statement_timeout_ms: AtomicU64,
    /// `storage.slow_query_threshold_ms` of `live`; [`UNSET`] for none.
    slow_query_threshold_ms: AtomicU64,
    /// Set by `heliosdb-nano start` so a reload pushes `[replication]` keys
    /// into the running server's HA registry.
    server_active: AtomicBool,
    /// Monotonic counter incremented on every successful `reload()` so external
    /// file-backed secrets (e.g. `[ai.provider.<name>] api_key_file`) are re-read.
    reload_generation: AtomicU64,
}

/// "No value" in the atomics of [`RuntimeConfig`].
const UNSET: u64 = u64::MAX;

fn to_atomic(value: Option<u64>) -> u64 {
    value.unwrap_or(UNSET)
}

fn from_atomic(value: u64) -> Option<u64> {
    (value != UNSET).then_some(value)
}

/// The server's default statement timeout of `config`, in milliseconds:
/// `storage.statement_timeout_ms`, else `storage.query_timeout_ms`, else
/// `performance.query_timeout_secs`.
pub fn default_statement_timeout_ms(config: &Config) -> Option<u64> {
    config
        .storage
        .statement_timeout_ms
        .or(config.storage.query_timeout_ms)
        .or(config
            .performance
            .query_timeout_secs
            .filter(|secs| *secs > 0)
            .map(|secs| secs.saturating_mul(1000)))
}

impl std::fmt::Debug for RuntimeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeConfig")
            .field("config_file", &*self.config_file.read())
            .field("auto_conf", &self.auto_conf)
            .field("pending", &*self.pending.read())
            .finish_non_exhaustive()
    }
}

impl RuntimeConfig {
    /// The layers of a handle opened with `config`. The config file is not
    /// known yet ([`Self::attach_config_file`]); `heliosdb.auto.conf` is in the
    /// data directory of a persistent database.
    pub fn shared(config: &Config) -> Arc<Self> {
        let data_dir = if config.storage.memory_only {
            None
        } else {
            config.storage.path.as_deref()
        };
        Self::shared_at(config, data_dir)
    }

    /// [`Self::shared`] for a handle whose data directory is not
    /// `config.storage.path` (`EmbeddedDatabase::new(path)` opens `path` with
    /// the default configuration); `None` for an in-memory database.
    pub fn shared_at(config: &Config, data_dir: Option<&Path>) -> Arc<Self> {
        let auto_conf = data_dir.map(auto_conf_path);
        let snapshot = Arc::new(config.clone());
        let runtime = Arc::new(Self {
            config_file: RwLock::new(None),
            auto_conf,
            command_line: RwLock::new(toml::Table::new()),
            live: RwLock::new(Arc::clone(&snapshot)),
            described: RwLock::new(snapshot),
            pending: RwLock::new(BTreeSet::new()),
            write_lock: Mutex::new(()),
            statement_timeout_ms: AtomicU64::new(to_atomic(default_statement_timeout_ms(config))),
            slow_query_threshold_ms: AtomicU64::new(to_atomic(config.storage.slow_query_threshold_ms)),
            server_active: AtomicBool::new(false),
            reload_generation: AtomicU64::new(1),
        });
        // An embedded opener read no file: everything it set is its own
        // layer. A server names its file with `attach_config_file`.
        if let Err(error) = runtime.derive_command_line(false) {
            tracing::debug!("runtime config: no command-line layer: {error}");
        }
        runtime
    }

    /// The server's default statement timeout now in effect (reloadable).
    pub fn default_statement_timeout_ms(&self) -> Option<u64> {
        from_atomic(self.statement_timeout_ms.load(Ordering::Relaxed))
    }

    /// The slow-query log threshold now in effect (reloadable).
    pub fn slow_query_threshold_ms(&self) -> Option<u64> {
        from_atomic(self.slow_query_threshold_ms.load(Ordering::Relaxed))
    }

    /// Mark this `RuntimeConfig` as the active server process's so reloads
    /// push `[replication]` settings into the live HA registry.
    pub fn mark_server_active(&self) {
        self.server_active.store(true, Ordering::Release);
    }

    /// Current reload epoch, incremented on every `reload()`.
    pub fn reload_generation(&self) -> u64 {
        self.reload_generation.load(Ordering::Acquire)
    }

    /// Name the config file the server started with, and derive the
    /// command-line layer from the configuration the handle was opened with.
    ///
    /// The server read `heliosdb.auto.conf` at start-up (`compose_startup_text`),
    /// so it counts as a file layer here.
    pub fn attach_config_file(&self, path: Option<PathBuf>) -> Result<()> {
        *self.config_file.write() = path;
        self.derive_command_line(true)
    }

    /// The command-line layer: what the configuration the handle was opened
    /// with differs in from the files (with `heliosdb.auto.conf` when the
    /// opener read it).
    fn derive_command_line(&self, with_auto: bool) -> Result<()> {
        let auto = if with_auto {
            self.current_auto()?
        } else {
            toml::Table::new()
        };
        let layered = self.load_files(&auto)?;
        let started = Arc::clone(&self.live.read());
        // Not validated: the files alone may need the command line to be
        // complete (a replication role given only as a flag).
        *self.command_line.write() = command_line_layer(&started, &load_unvalidated(&layered, &[])?);
        Ok(())
    }

    /// The configuration in effect for the reloadable keys.
    pub fn live(&self) -> Arc<Config> {
        Arc::clone(&self.live.read())
    }

    /// The `heliosdb.auto.conf` path, if the database has one.
    pub fn auto_conf_path(&self) -> Option<&Path> {
        self.auto_conf.as_deref()
    }

    /// Whether `key` changed in the files and waits for a restart.
    pub fn pending_restart(&self, key: &str) -> bool {
        self.pending.read().contains(key)
    }

    /// The source of `key`'s effective value.
    pub fn source_of(&self, key: &str) -> KeySource {
        if flatten(&self.command_line.read()).contains_key(key) {
            return KeySource::CommandLine;
        }
        if let Some(path) = &self.auto_conf {
            if read_auto_conf(path)
                .map(|t| flatten(&t).contains_key(key))
                .unwrap_or(false)
            {
                return KeySource::AlterSystem;
            }
        }
        if let Some(path) = self.config_file.read().as_deref() {
            let in_file = std::fs::read_to_string(path)
                .ok()
                .and_then(|text| text.parse::<toml::Table>().ok())
                .is_some_and(|t| flatten(&t).contains_key(key));
            if in_file {
                return KeySource::ConfigFile;
            }
        }
        KeySource::Default
    }

    /// Every key of the effective configuration: `(key, value, source,
    /// context, pending_restart)`, sorted by key. The value is the one the
    /// files describe; for a reloadable key that is also the value in effect.
    pub fn rows(&self) -> Vec<(String, String, KeySource, ParamContext, bool)> {
        let described = Arc::clone(&self.described.read());
        let Ok(toml::Value::Table(table)) = toml::Value::try_from(&*described) else {
            return Vec::new();
        };
        flatten(&table)
            .into_iter()
            .map(|(key, value)| {
                let shown = if is_secret(&key) {
                    "<redacted>".to_string()
                } else {
                    render(&value)
                };
                let source = self.source_of(&key);
                let context = key_context(&key);
                let pending = self.pending_restart(&key);
                (key, shown, source, context, pending)
            })
            .collect()
    }

    /// The config file with `auto_edit` (the `heliosdb.auto.conf` table as it
    /// is, or as it would be written) laid over it.
    fn load_files(&self, auto_edit: &toml::Table) -> Result<toml::Table> {
        let mut base = match self.config_file.read().as_deref() {
            Some(path) => {
                let text =
                    std::fs::read_to_string(path).map_err(|e| Error::config(format!("{}: {e}", path.display())))?;
                // On its own first, so an error names the line in the file.
                Config::load_report(&text).map_err(|e| Error::config(format!("{}: {e}", path.display())))?;
                parse_table(&text, path)?
            }
            None => toml::Table::new(),
        };
        overlay(&mut base, auto_edit);
        Ok(base)
    }

    /// Check `auto_edit` (the `heliosdb.auto.conf` table about to be written)
    /// twice: the config file with it must load on its own, as the next start
    /// loads it before any flag applies (otherwise a command-line value of the
    /// same key would hide a value the next start cannot read); and with the
    /// command-line layer over it, the result must validate.
    fn check_edit(&self, auto_edit: &toml::Table, must_know: &[&str]) -> Result<()> {
        let mut layered = self.load_files(auto_edit)?;
        load_unvalidated(&layered, must_know)?;
        overlay(&mut layered, &self.command_line.read());
        load_checked(&layered, must_know)?;
        Ok(())
    }

    fn current_auto(&self) -> Result<toml::Table> {
        match &self.auto_conf {
            Some(path) => read_auto_conf(path),
            None => Ok(toml::Table::new()),
        }
    }

    /// `ALTER SYSTEM SET key = value` (`Some`) or `ALTER SYSTEM RESET key` /
    /// `SET key = DEFAULT` (`None`). The value is checked by loading the whole
    /// layered configuration with it before the file is written. The change
    /// takes effect at the next reload (a reloadable key) or restart.
    pub fn alter_system(&self, key: &str, value: Option<&str>) -> Result<()> {
        let _serial = self.write_lock.lock();
        let Some(path) = self.auto_conf.clone() else {
            return Err(Error::config(
                "ALTER SYSTEM needs a database with a data directory: an in-memory database has no heliosdb.auto.conf",
            ));
        };
        let key = key.trim().to_ascii_lowercase();
        let mut auto = self.current_auto()?;
        match value {
            None => {
                // RESET of a key the file does not hold is a no-op, but the
                // key must still be one the loader knows.
                check_known(&key)?;
                let mut probe = auto.clone();
                remove_path(&mut probe, &key);
                self.check_edit(&probe, &[])?;
                auto = probe;
            }
            Some(raw) => {
                check_known(&key)?;
                let mut last_error = None;
                let mut accepted = None;
                for candidate in value_candidates(raw) {
                    let mut probe = auto.clone();
                    set_path(&mut probe, &key, candidate)?;
                    match self.check_edit(&probe, &[key.as_str()]) {
                        Ok(()) => {
                            accepted = Some(probe);
                            break;
                        }
                        Err(e) if e.to_string().contains("unrecognized configuration parameter") => return Err(e),
                        Err(e) => last_error = Some(e),
                    }
                }
                auto = match (accepted, last_error) {
                    (Some(table), _) => table,
                    // `QueryExecution` with PostgreSQL's wording: 22023.
                    (None, Some(e)) => {
                        return Err(Error::query_execution(format!(
                            "invalid value for parameter \"{key}\": \"{raw}\": {e}"
                        )))
                    }
                    (None, None) => {
                        return Err(Error::query_execution(format!("invalid value for parameter \"{key}\"")))
                    }
                };
            }
        }
        write_auto_conf(&path, &auto)?;
        tracing::info!(
            "ALTER SYSTEM: {} {key} in {}",
            if value.is_some() { "set" } else { "reset" },
            path.display()
        );
        Ok(())
    }

    /// `ALTER SYSTEM RESET ALL`: empty `heliosdb.auto.conf`.
    pub fn alter_system_reset_all(&self) -> Result<()> {
        let _serial = self.write_lock.lock();
        let Some(path) = self.auto_conf.clone() else {
            return Err(Error::config(
                "ALTER SYSTEM needs a database with a data directory: an in-memory database has no heliosdb.auto.conf",
            ));
        };
        self.check_edit(&toml::Table::new(), &[])?;
        write_auto_conf(&path, &toml::Table::new())?;
        tracing::info!("ALTER SYSTEM: reset all in {}", path.display());
        Ok(())
    }

    /// Re-read the config file and `heliosdb.auto.conf`. Everything is
    /// validated before anything changes; then the reloadable keys take
    /// effect (each change logged) and the other changed keys are recorded as
    /// pending a restart.
    pub fn reload(&self) -> Result<ReloadReport> {
        let _serial = self.write_lock.lock();
        let auto = self.current_auto()?;
        let mut layered = self.load_files(&auto)?;
        overlay(&mut layered, &self.command_line.read());
        let next = load_checked(&layered, &[])?;

        let live = self.live();
        let (Ok(toml::Value::Table(before)), Ok(toml::Value::Table(after))) =
            (toml::Value::try_from(&*live), toml::Value::try_from(&next))
        else {
            return Err(Error::config("reload: the configuration does not serialize"));
        };
        let before = flatten(&before);
        let after = flatten(&after);
        let keys: BTreeSet<&String> = before.keys().chain(after.keys()).collect();

        let mut applied_config = (*live).clone();
        let mut report = ReloadReport::default();
        let mut pending = BTreeSet::new();
        for key in keys {
            let old = before.get(key);
            let new = after.get(key);
            if old == new {
                continue;
            }
            if key_context(key) == ParamContext::Sighup {
                apply_reloadable(&mut applied_config, &next, key);
                let shown = |v: Option<&toml::Value>| v.map_or_else(|| "(unset)".to_string(), render);
                tracing::info!(
                    "reload: parameter \"{key}\" changed from {} to {}",
                    shown(old),
                    shown(new)
                );
                report.applied.push((key.clone(), shown(old), shown(new)));
            } else {
                tracing::info!("reload: parameter \"{key}\" changed; it takes effect after a restart");
                pending.insert(key.clone());
            }
        }
        report.pending_restart = pending.iter().cloned().collect();
        self.statement_timeout_ms.store(
            to_atomic(default_statement_timeout_ms(&applied_config)),
            Ordering::Relaxed,
        );
        self.slow_query_threshold_ms.store(
            to_atomic(applied_config.storage.slow_query_threshold_ms),
            Ordering::Relaxed,
        );
        #[cfg(feature = "ha-tier1")]
        if self.server_active.load(Ordering::Acquire) {
            crate::replication::online_ops::settings::push_live_replication_config(&applied_config);
        }
        *self.live.write() = Arc::new(applied_config);
        *self.described.write() = Arc::new(next);
        *self.pending.write() = pending;
        self.reload_generation.fetch_add(1, Ordering::AcqRel);
        Ok(report)
    }
}

/// Reload `runtime` (a database's [`crate::EmbeddedDatabase::runtime_config`])
/// on every SIGHUP, for as long as the process runs. A reload that fails is
/// logged and changes nothing. Must be called on a Tokio runtime.
///
/// It holds the configuration layers, not the database: a switchover or a
/// promotion waits until it holds the last handle of the database.
#[cfg(unix)]
pub fn spawn_sighup_reload(runtime: Arc<RuntimeConfig>) {
    use tokio::signal::unix::{signal, SignalKind};
    let mut hangup = match signal(SignalKind::hangup()) {
        Ok(listener) => listener,
        Err(error) => {
            tracing::warn!("failed to install the SIGHUP handler: {error}; reload with SELECT pg_reload_conf()");
            return;
        }
    };
    tokio::spawn(async move {
        while hangup.recv().await.is_some() {
            let runtime = Arc::clone(&runtime);
            let outcome = tokio::task::spawn_blocking(move || runtime.reload()).await;
            match outcome {
                Ok(Ok(report)) => tracing::info!(
                    "SIGHUP: configuration reloaded ({} applied, {} pending restart)",
                    report.applied.len(),
                    report.pending_restart.len()
                ),
                Ok(Err(error)) => tracing::error!("SIGHUP: configuration not reloaded, nothing changed: {error}"),
                Err(error) => tracing::error!("SIGHUP: reload task failed: {error}"),
            }
        }
    });
}

/// Copy the reloadable `key` from `from` into `into`.
fn apply_reloadable(into: &mut Config, from: &Config, key: &str) {
    match key {
        "ai.default_chat" => into.ai.default_chat = from.ai.default_chat.clone(),
        "ai.default_embedding" => into.ai.default_embedding = from.ai.default_embedding.clone(),
        k if k.starts_with("ai.provider.") => into.ai.provider = from.ai.provider.clone(),
        "performance.query_timeout_secs" => into.performance.query_timeout_secs = from.performance.query_timeout_secs,
        "replication.max_standby_lag" => into.replication.max_standby_lag = from.replication.max_standby_lag.clone(),
        "replication.min_acks" => into.replication.min_acks = from.replication.min_acks,
        "replication.on_unrecoverable" => into.replication.on_unrecoverable = from.replication.on_unrecoverable.clone(),
        "replication.sync_mode" => into.replication.sync_mode = from.replication.sync_mode.clone(),
        "replication.sync_timeout_action" => {
            into.replication.sync_timeout_action = from.replication.sync_timeout_action.clone()
        }
        "replication.sync_timeout_ms" => into.replication.sync_timeout_ms = from.replication.sync_timeout_ms,
        "shard.move_copy_rate" => into.shard.move_copy_rate = from.shard.move_copy_rate,
        "shard.rebalance_imbalance_percent" => {
            into.shard.rebalance_imbalance_percent = from.shard.rebalance_imbalance_percent
        }
        "shard.rebalance_interval_secs" => into.shard.rebalance_interval_secs = from.shard.rebalance_interval_secs,
        "shard.rebalance_max_batch_slots" => {
            into.shard.rebalance_max_batch_slots = from.shard.rebalance_max_batch_slots
        }
        "shard.rebalance_metric" => into.shard.rebalance_metric = from.shard.rebalance_metric.clone(),
        "shard.rebalancer_enabled" => into.shard.rebalancer_enabled = from.shard.rebalancer_enabled,
        "shard.verify_write_groups" => into.shard.verify_write_groups = from.shard.verify_write_groups,
        "storage.query_timeout_ms" => into.storage.query_timeout_ms = from.storage.query_timeout_ms,
        "storage.slow_query_threshold_ms" => {
            into.storage.slow_query_threshold_ms = from.storage.slow_query_threshold_ms
        }
        "storage.statement_timeout_ms" => into.storage.statement_timeout_ms = from.storage.statement_timeout_ms,
        _ => {}
    }
}

/// Refuse a key the loader does not know: load a file that holds only the key
/// and see whether the loader reports it as unknown. A placeholder of the
/// wrong type fails to load instead, so the next type is tried.
fn check_known(key: &str) -> Result<()> {
    for candidate in [
        toml::Value::Boolean(false),
        toml::Value::Integer(0),
        toml::Value::String(String::new()),
    ] {
        let mut table = toml::Table::new();
        set_path(&mut table, key, candidate)?;
        let Ok(text) = to_text(&table) else { continue };
        match Config::load_report(&text) {
            Ok((_, warnings)) => {
                let unknown = warnings.iter().any(|w| {
                    matches!(
                        w.kind,
                        ConfigWarningKind::UnknownKey | ConfigWarningKind::UnknownSection
                    ) && (w.path == key || key.starts_with(&format!("{}.", w.path)))
                });
                return if unknown { Err(unrecognized(key)) } else { Ok(()) };
            }
            // A section that refuses unknown fields fails the load instead.
            Err(e) if e.to_string().contains("unknown field") => return Err(unrecognized(key)),
            // A type error means the key exists with another type.
            Err(_) => continue,
        }
    }
    Ok(())
}

/// The TOML values an `ALTER SYSTEM` value may mean, most likely first.
/// A quoted value is a string first; a bare one is a boolean, an integer or
/// a float when it reads as one.
pub fn value_candidates(raw: &str) -> Vec<toml::Value> {
    let trimmed = raw.trim();
    let quoted = trimmed.len() >= 2 && trimmed.starts_with('\'') && trimmed.ends_with('\'');
    let text = if quoted {
        trimmed.get(1..trimmed.len() - 1).unwrap_or_default().replace("''", "'")
    } else {
        trimmed.to_string()
    };
    let mut natural = Vec::new();
    match text.to_ascii_lowercase().as_str() {
        "on" | "true" | "yes" => natural.push(toml::Value::Boolean(true)),
        "off" | "false" | "no" => natural.push(toml::Value::Boolean(false)),
        _ => {}
    }
    if let Ok(int) = text.parse::<i64>() {
        natural.push(toml::Value::Integer(int));
    } else if let Ok(float) = text.parse::<f64>() {
        natural.push(toml::Value::Float(float));
    }
    let string = toml::Value::String(text);
    if quoted {
        std::iter::once(string).chain(natural).collect()
    } else {
        natural.into_iter().chain(std::iter::once(string)).collect()
    }
}

/// Whether `key` holds a secret, which is never shown.
pub fn is_secret(key: &str) -> bool {
    let last = key.rsplit('.').next().unwrap_or(key);
    last.contains("secret") || last == "password" || last.ends_with("_password") || last == "master_key"
}

/// A TOML value the way `SHOW` prints it.
pub fn render(value: &toml::Value) -> String {
    match value {
        toml::Value::String(s) => s.clone(),
        toml::Value::Boolean(b) => if *b { "on" } else { "off" }.to_string(),
        other => other.to_string(),
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
