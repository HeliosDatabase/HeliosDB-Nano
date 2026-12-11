//! Developer diagnostics (`doctor`), micro-benchmark runner (`bench`), and
//! copy-paste quickstart snippets for HeliosDB Nano.

use std::fmt::Write as _;
use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use clap::Args;
use serde::Serialize;
use tempfile::TempDir;

use crate::admin::socket::ADMIN_SOCKET_FILE;
use crate::config::{Config, TransactionIsolation, WalSyncModeConfig};
use crate::{EmbeddedDatabase, Error, Result, Value};

const DEFAULT_DEV_DATA_DIR: &str = "./heliosdb-dev";
const OPEN_FILES_MIN_RECOMMENDED: u64 = 4096;
const PG_PROBE_TIMEOUT_MS: u64 = 150;
const BENCH_BATCH_SIZE: usize = 1000;
const PLPGSQL_LOOP_SQL: &str =
    "DO $$ DECLARE i INT := 0; s INT := 0; BEGIN WHILE i < 1000 LOOP s := s + i; i := i + 1; END LOOP; END $$;";

/// Arguments for `heliosdb-nano doctor`.
#[derive(Debug, Clone, Args)]
pub struct DoctorArgs {
    /// Database data directory to inspect.
    #[arg(short, long, value_name = "DIR")]
    pub data_dir: Option<PathBuf>,
    /// Optional path to `heliosdb.toml`.
    #[arg(short, long, value_name = "FILE")]
    pub config: Option<PathBuf>,
    /// PostgreSQL wire protocol port to probe on `127.0.0.1`.
    #[arg(long, default_value_t = 5432)]
    pub pg_port: u16,
    /// Output format (`text` or `json`).
    #[arg(long, default_value = "text")]
    pub format: String,
}

/// A single diagnostic check emitted by [`inspect_doctor`].
#[derive(Debug, Clone, Serialize)]
pub struct DoctorCheck {
    /// Stable check identifier.
    pub name: String,
    /// Check outcome (`"ok"`, `"warn"`, `"info"`, or `"error"`).
    pub status: String,
    /// Observed environment or configuration detail.
    pub detail: String,
    /// Optional actionable tuning or remediation hint.
    pub recommendation: Option<String>,
}

/// Complete host, storage, configuration, and listener readiness report.
#[derive(Debug, Clone, Serialize)]
pub struct DoctorReport {
    /// Highest severity status across all checks (`"ok"`, `"warn"`, or `"error"`).
    pub overall: String,
    /// Ordered list of diagnostic checks.
    pub checks: Vec<DoctorCheck>,
}

/// Arguments for the built-in `heliosdb-nano bench` micro-benchmark runner.
#[derive(Debug, Clone, Args)]
pub struct CliBenchArgs {
    /// Directory for on-disk RocksDB storage (uses a temporary directory when omitted).
    #[arg(short, long, value_name = "DIR")]
    pub data_dir: Option<PathBuf>,
    /// Run in pure in-memory mode instead of RocksDB on disk.
    #[arg(short, long)]
    pub memory: bool,
    /// Number of rows to seed into `t_bench`.
    #[arg(long, default_value_t = 5000)]
    pub rows: usize,
    /// Number of measured iterations per workload.
    #[arg(long, default_value_t = 500)]
    pub iterations: usize,
    /// Workload suite to run (`all`, `oltp`, `scan`, or `plpgsql`).
    #[arg(long, default_value = "all")]
    pub suite: String,
    /// Output format (`text` or `json`).
    #[arg(long, default_value = "text")]
    pub format: String,
}

/// Latency and throughput metrics for a single benchmark workload.
#[derive(Debug, Clone, Serialize)]
pub struct BenchWorkloadResult {
    /// Workload name.
    pub name: String,
    /// Number of measured iterations executed.
    pub iterations: usize,
    /// Total wall-clock time for all iterations in milliseconds.
    pub total_ms: f64,
    /// Sustained operations per second.
    pub ops_per_sec: f64,
    /// Minimum per-operation latency in milliseconds.
    pub min_ms: f64,
    /// Median (50th percentile) per-operation latency in milliseconds.
    pub p50_ms: f64,
    /// 95th percentile per-operation latency in milliseconds.
    pub p95_ms: f64,
    /// 99th percentile per-operation latency in milliseconds.
    pub p99_ms: f64,
    /// Maximum per-operation latency in milliseconds.
    pub max_ms: f64,
}

/// Aggregated report produced by the CLI micro-benchmark runner.
#[derive(Debug, Clone, Serialize)]
pub struct CliBenchReport {
    /// Storage mode (`"memory"` or `"disk"`).
    pub mode: String,
    /// Number of seeded rows in `t_bench`.
    pub rows: usize,
    /// Measured iterations per workload.
    pub iterations: usize,
    /// Selected suite name.
    pub suite: String,
    /// Time spent creating schema, seeding rows, and building secondary index in milliseconds.
    pub seed_ms: f64,
    /// Per-workload results.
    pub workloads: Vec<BenchWorkloadResult>,
}

const fn wal_sync_mode_label(mode: WalSyncModeConfig) -> &'static str {
    match mode {
        WalSyncModeConfig::Sync => "sync",
        WalSyncModeConfig::Async => "async",
        WalSyncModeConfig::GroupCommit => "group_commit",
    }
}

const fn isolation_label(isolation: TransactionIsolation) -> &'static str {
    match isolation {
        TransactionIsolation::ReadUncommitted => "READ UNCOMMITTED",
        TransactionIsolation::ReadCommitted => "READ COMMITTED",
        TransactionIsolation::RepeatableRead => "REPEATABLE READ",
        TransactionIsolation::Serializable => "SERIALIZABLE",
    }
}

/// Run non-failing host, data directory, configuration, and port readiness checks.
pub fn inspect_doctor(args: &DoctorArgs) -> DoctorReport {
    let checks = vec![
        check_cpu_threads(),
        check_open_files_limit(),
        check_data_directory(args.data_dir.as_deref()),
        check_config_and_durability(args.config.as_deref(), args.data_dir.as_deref()),
        check_pg_wire_port(args.pg_port),
    ];

    let overall = if checks.iter().any(|c| c.status == "error") {
        "error"
    } else if checks.iter().any(|c| c.status == "warn") {
        "warn"
    } else {
        "ok"
    }
    .to_string();

    DoctorReport { overall, checks }
}

fn check_cpu_threads() -> DoctorCheck {
    match std::thread::available_parallelism() {
        Ok(threads) => DoctorCheck {
            name: "cpu_threads".to_string(),
            status: "ok".to_string(),
            detail: format!("{threads} hardware thread(s) available"),
            recommendation: None,
        },
        Err(err) => DoctorCheck {
            name: "cpu_threads".to_string(),
            status: "warn".to_string(),
            detail: format!("unable to determine available parallelism: {err}"),
            recommendation: Some("Verify OS scheduler / cgroup CPU quota visibility.".to_string()),
        },
    }
}

#[cfg(unix)]
fn check_open_files_limit() -> DoctorCheck {
    let mut rl = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `rl` is a valid, stack-allocated `libc::rlimit` passed by mutable reference.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        return DoctorCheck {
            name: "open_files_limit".to_string(),
            status: "warn".to_string(),
            detail: format!("getrlimit(RLIMIT_NOFILE) failed: {err}"),
            recommendation: Some("Ensure `ulimit -n 65536` for RocksDB SSTables and client sockets.".to_string()),
        };
    }

    let soft = u64::from(rl.rlim_cur);
    let hard = u64::from(rl.rlim_max);
    if soft >= OPEN_FILES_MIN_RECOMMENDED {
        DoctorCheck {
            name: "open_files_limit".to_string(),
            status: "ok".to_string(),
            detail: format!("RLIMIT_NOFILE soft={soft}, hard={hard}"),
            recommendation: None,
        }
    } else {
        DoctorCheck {
            name: "open_files_limit".to_string(),
            status: "warn".to_string(),
            detail: format!("RLIMIT_NOFILE soft={soft}, hard={hard} (< {OPEN_FILES_MIN_RECOMMENDED} recommended)"),
            recommendation: Some("Raise the open-file descriptor limit: `ulimit -n 65536`.".to_string()),
        }
    }
}

#[cfg(not(unix))]
fn check_open_files_limit() -> DoctorCheck {
    DoctorCheck {
        name: "open_files_limit".to_string(),
        status: "info".to_string(),
        detail: "RLIMIT_NOFILE check is only supported on Unix platforms".to_string(),
        recommendation: None,
    }
}

fn dir_has_wal_files(dir: &Path) -> bool {
    let has_log_in = |path: &Path| -> bool {
        fs::read_dir(path)
            .ok()
            .into_iter()
            .flatten()
            .flatten()
            .any(|entry| entry.path().extension().and_then(|ext| ext.to_str()) == Some("log"))
    };
    has_log_in(dir) || (dir.join("wal").is_dir() && has_log_in(&dir.join("wal")))
}

fn probe_dir_writable(dir: &Path) -> bool {
    let probe_path = dir.join(".doctor_write_probe");
    match OpenOptions::new().write(true).create_new(true).open(&probe_path) {
        Ok(file) => {
            drop(file);
            let _ = fs::remove_file(&probe_path);
            true
        }
        Err(err) if err.kind() == ErrorKind::AlreadyExists => {
            fs::metadata(dir).is_ok_and(|m| !m.permissions().readonly())
        }
        Err(_) => false,
    }
}

fn check_data_directory(data_dir: Option<&Path>) -> DoctorCheck {
    let (dir, is_fallback) = match data_dir {
        Some(path) => (path, false),
        None => (Path::new(DEFAULT_DEV_DATA_DIR), true),
    };
    let origin = if is_fallback { "default dev path" } else { "configured" };

    if !dir.exists() {
        return DoctorCheck {
            name: "data_directory".to_string(),
            status: "info".to_string(),
            detail: format!("{} ({origin}) does not exist yet (exists=false)", dir.display()),
            recommendation: Some(format!(
                "Pass `--data-dir <DIR>` or run `heliosdb-nano start --data-dir {}` to initialize it.",
                dir.display()
            )),
        };
    }

    if !dir.is_dir() {
        return DoctorCheck {
            name: "data_directory".to_string(),
            status: "warn".to_string(),
            detail: format!("{} ({origin}) exists but is not a directory", dir.display()),
            recommendation: Some("Point `--data-dir` to a writable directory.".to_string()),
        };
    }

    let writable = probe_dir_writable(dir);
    let has_store = dir.join("CURRENT").is_file();
    let has_wal = dir_has_wal_files(dir);
    let has_admin_socket = dir.join(ADMIN_SOCKET_FILE).exists();

    let detail = format!(
        "{} ({origin}): exists=true, writable={writable}, rocksdb_store={has_store}, rocksdb_wal={has_wal}, admin_socket={has_admin_socket}",
        dir.display()
    );

    if writable {
        DoctorCheck {
            name: "data_directory".to_string(),
            status: "ok".to_string(),
            detail,
            recommendation: None,
        }
    } else {
        DoctorCheck {
            name: "data_directory".to_string(),
            status: "warn".to_string(),
            detail,
            recommendation: Some(format!(
                "Grant write permissions on `{}` for the HeliosDB Nano process user.",
                dir.display()
            )),
        }
    }
}

fn check_config_and_durability(config_path: Option<&Path>, data_dir: Option<&Path>) -> DoctorCheck {
    let candidate_from_data_dir = data_dir
        .unwrap_or_else(|| Path::new(DEFAULT_DEV_DATA_DIR))
        .join("heliosdb.toml");

    let (source_label, loaded_cfg, warnings, load_error) = if let Some(path) = config_path {
        match fs::read_to_string(path) {
            Ok(content) => match Config::load_report(&content) {
                Ok((cfg, warns)) => (format!("file `{}`", path.display()), cfg, warns, None),
                Err(err) => (
                    format!("file `{}` (parse error; showing defaults)", path.display()),
                    Config::default(),
                    Vec::new(),
                    Some(err.to_string()),
                ),
            },
            Err(err) => (
                format!("file `{}` (unreadable; showing defaults)", path.display()),
                Config::default(),
                Vec::new(),
                Some(err.to_string()),
            ),
        }
    } else if candidate_from_data_dir.is_file() {
        match fs::read_to_string(&candidate_from_data_dir) {
            Ok(content) => match Config::load_report(&content) {
                Ok((cfg, warns)) => (
                    format!("file `{}`", candidate_from_data_dir.display()),
                    cfg,
                    warns,
                    None,
                ),
                Err(err) => (
                    format!(
                        "file `{}` (parse error; showing defaults)",
                        candidate_from_data_dir.display()
                    ),
                    Config::default(),
                    Vec::new(),
                    Some(err.to_string()),
                ),
            },
            Err(err) => (
                format!(
                    "file `{}` (unreadable; showing defaults)",
                    candidate_from_data_dir.display()
                ),
                Config::default(),
                Vec::new(),
                Some(err.to_string()),
            ),
        }
    } else {
        ("built-in defaults".to_string(), Config::default(), Vec::new(), None)
    };

    let profile_label = loaded_cfg
        .profile
        .map(|p| format!("profile={}, ", p.as_str()))
        .unwrap_or_default();
    let wal_sync = wal_sync_mode_label(loaded_cfg.storage.wal_sync_mode);
    let durable_commit = loaded_cfg.storage.durable_commit;
    let isolation = isolation_label(loaded_cfg.storage.transaction_isolation);
    let elide_latest = loaded_cfg.storage.elide_latest_version;
    let result_cache_bytes = loaded_cfg.performance.result_cache_max_bytes;
    let max_connections = loaded_cfg.server.max_connections;

    let mut detail = format!(
        "source={source_label}; {profile_label}storage.wal_sync_mode={wal_sync}, storage.durable_commit={durable_commit}, \
         storage.transaction_isolation={isolation}, storage.elide_latest_version={elide_latest}, \
         performance.result_cache_max_bytes={result_cache_bytes}, server.max_connections={max_connections}"
    );
    if !warnings.is_empty() {
        let _ = write!(detail, ", config_warnings={}", warnings.len());
    }
    if let Some(ref err) = load_error {
        let _ = write!(detail, ", error={err}");
    }

    let status = if load_error.is_some() || !warnings.is_empty() {
        "warn"
    } else {
        "ok"
    };

    let recommendation = if load_error.is_some() {
        Some("Fix the TOML configuration error or omit `--config` to inspect defaults.".to_string())
    } else if let Some(first_warn) = warnings.first() {
        Some(format!(
            "Review config warning(s), starting with: {}",
            first_warn.message
        ))
    } else if loaded_cfg.storage.wal_sync_mode != WalSyncModeConfig::GroupCommit || durable_commit {
        Some(
            "For concurrent OLTP deployments use `--profile oltp` (durable group_commit, max_connections=256); \
             run `heliosdb-nano config profiles` for all workload bundles, `--no-durable` / `--profile fast` \
             for crash-safe-only runs, or `SET synchronous_commit = off` per session for bulk loads."
                .to_string(),
        )
    } else {
        Some(
            "Ensure `server.max_connections >= client_pool` (or `--profile oltp`); use \
             `SET synchronous_commit = off` per session or `--no-durable` when per-COMMIT fsync is not required."
                .to_string(),
        )
    };

    DoctorCheck {
        name: "config_and_durability".to_string(),
        status: status.to_string(),
        detail,
        recommendation,
    }
}

fn check_pg_wire_port(pg_port: u16) -> DoctorCheck {
    let addr = SocketAddr::from(([127, 0, 0, 1], pg_port));
    let timeout = Duration::from_millis(PG_PROBE_TIMEOUT_MS);
    match TcpStream::connect_timeout(&addr, timeout) {
        Ok(stream) => {
            drop(stream);
            DoctorCheck {
                name: "pg_wire_port".to_string(),
                status: "ok".to_string(),
                detail: format!("{addr} is listening (actively accepting connections)"),
                recommendation: None,
            }
        }
        Err(err) if err.kind() == ErrorKind::ConnectionRefused => DoctorCheck {
            name: "pg_wire_port".to_string(),
            status: "ok".to_string(),
            detail: format!("{addr} is available (no listener currently bound)"),
            recommendation: None,
        },
        Err(err) => DoctorCheck {
            name: "pg_wire_port".to_string(),
            status: "warn".to_string(),
            detail: format!("{addr} probe failed within {PG_PROBE_TIMEOUT_MS}ms: {err}"),
            recommendation: Some(
                "Check loopback firewall rules or pass `--pg-port <PORT>` to probe another port.".to_string(),
            ),
        },
    }
}

/// Format and print the [`DoctorReport`] in `text` or `json` format.
pub fn run_doctor(args: &DoctorArgs) -> Result<()> {
    let report = inspect_doctor(args);
    if args.format.eq_ignore_ascii_case("json") {
        let json = serde_json::to_string_pretty(&report)
            .map_err(|e| Error::config(format!("failed to serialize doctor report: {e}")))?;
        println!("{json}");
        return Ok(());
    }

    println!("HeliosDB Nano Doctor (overall: {})", report.overall.to_uppercase());
    println!("{}", "-".repeat(72));
    for check in &report.checks {
        println!(
            "{:<24} [{:<4}] {}",
            check.name,
            check.status.to_uppercase(),
            check.detail
        );
        if let Some(ref rec) = check.recommendation {
            println!("{:<24}        tip: {rec}", "");
        }
    }
    Ok(())
}

const fn nanos_to_ms(nanos: u128) -> f64 {
    (nanos as f64) / 1_000_000.0
}

fn percentile_ms(sorted_nanos: &[u128], pct: usize) -> f64 {
    let Some(first) = sorted_nanos.first().copied() else {
        return 0.0;
    };
    if sorted_nanos.len() == 1 {
        return nanos_to_ms(first);
    }
    let rank = (sorted_nanos.len().saturating_sub(1) * pct + 50) / 100;
    let selected = sorted_nanos.get(rank).copied().unwrap_or(first);
    nanos_to_ms(selected)
}

fn summarize_workload(name: &str, durations: &[Duration], total_elapsed: Duration) -> BenchWorkloadResult {
    let iterations = durations.len();
    let mut sorted_nanos: Vec<u128> = durations.iter().map(Duration::as_nanos).collect();
    sorted_nanos.sort_unstable();

    let total_secs = total_elapsed.as_secs_f64();
    let ops_per_sec = if total_secs > 0.0 {
        (iterations as f64) / total_secs
    } else {
        0.0
    };

    BenchWorkloadResult {
        name: name.to_string(),
        iterations,
        total_ms: total_secs * 1000.0,
        ops_per_sec,
        min_ms: sorted_nanos.first().copied().map_or(0.0, nanos_to_ms),
        p50_ms: percentile_ms(&sorted_nanos, 50),
        p95_ms: percentile_ms(&sorted_nanos, 95),
        p99_ms: percentile_ms(&sorted_nanos, 99),
        max_ms: sorted_nanos.last().copied().map_or(0.0, nanos_to_ms),
    }
}

fn measure_workload<F>(name: &str, iterations: usize, mut op: F) -> Result<BenchWorkloadResult>
where
    F: FnMut(usize) -> Result<()>,
{
    let mut durations = Vec::with_capacity(iterations);
    let wall_start = Instant::now();
    for iter in 0..iterations {
        let start = Instant::now();
        op(iter)?;
        durations.push(start.elapsed());
    }
    let total_elapsed = wall_start.elapsed();
    Ok(summarize_workload(name, &durations, total_elapsed))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BenchSuite {
    All,
    Oltp,
    Scan,
    Plpgsql,
}

impl BenchSuite {
    fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "all" => Ok(Self::All),
            "oltp" => Ok(Self::Oltp),
            "scan" => Ok(Self::Scan),
            "plpgsql" => Ok(Self::Plpgsql),
            other => Err(Error::config(format!(
                "unknown bench suite `{other}`; expected one of: all, oltp, scan, plpgsql"
            ))),
        }
    }

    const fn include_oltp(self) -> bool {
        matches!(self, Self::All | Self::Oltp)
    }

    const fn include_scan(self) -> bool {
        matches!(self, Self::All | Self::Scan)
    }

    const fn include_plpgsql(self) -> bool {
        matches!(self, Self::All | Self::Plpgsql)
    }
}

fn execute_cli_bench(args: &CliBenchArgs) -> Result<CliBenchReport> {
    if args.rows == 0 || args.iterations == 0 {
        return Err(Error::config("`--rows` and `--iterations` must both be at least 1"));
    }
    let suite = BenchSuite::parse(&args.suite)?;

    let temp_dir = (!args.memory && args.data_dir.is_none())
        .then(TempDir::new)
        .transpose()?;
    let db = if args.memory {
        EmbeddedDatabase::new_in_memory()?
    } else if let Some(ref dir) = args.data_dir {
        fs::create_dir_all(dir)?;
        EmbeddedDatabase::new(dir)?
    } else if let Some(ref dir) = temp_dir {
        EmbeddedDatabase::new(dir.path())?
    } else {
        return Err(Error::config("unable to resolve benchmark data directory"));
    };

    let seed_start = Instant::now();
    db.execute("DROP TABLE IF EXISTS t_bench")?;
    db.execute("CREATE TABLE t_bench (id INT4 PRIMARY KEY, grp INT4, val INT8, pad TEXT)")?;

    let mut batch: Vec<Vec<Value>> = Vec::with_capacity(BENCH_BATCH_SIZE);
    for idx in 0..args.rows {
        let id = i32::try_from(idx + 1).map_err(|_| Error::config("`--rows` exceeds INT4 primary key range"))?;
        let grp = i32::try_from((idx % 50) + 1).map_err(|_| Error::config("group value exceeds INT4 range"))?;
        let val = i64::try_from(idx)
            .map(|v| v.saturating_mul(7))
            .map_err(|_| Error::config("value exceeds INT8 range"))?;
        batch.push(vec![
            Value::Int4(id),
            Value::Int4(grp),
            Value::Int8(val),
            Value::String("heliosdb-bench-payload-0123456789abcdef".to_string()),
        ]);
        if batch.len() == BENCH_BATCH_SIZE {
            db.execute_many_params(
                "INSERT INTO t_bench (id, grp, val, pad) VALUES ($1, $2, $3, $4)",
                &batch,
            )?;
            batch.clear();
        }
    }
    if !batch.is_empty() {
        db.execute_many_params(
            "INSERT INTO t_bench (id, grp, val, pad) VALUES ($1, $2, $3, $4)",
            &batch,
        )?;
    }
    db.execute("CREATE INDEX idx_t_bench_grp ON t_bench(grp)")?;
    let seed_ms = seed_start.elapsed().as_secs_f64() * 1000.0;

    let mut workloads = Vec::new();
    let row_count = args.rows;

    if suite.include_oltp() {
        workloads.push(measure_workload("pk_point_lookup", args.iterations, |iter| {
            let id =
                i32::try_from((iter % row_count) + 1).map_err(|_| Error::config("row index exceeds INT4 range"))?;
            let _rows = db.query_params("SELECT val FROM t_bench WHERE id = $1", &[Value::Int4(id)])?;
            Ok(())
        })?);

        workloads.push(measure_workload("pk_point_update", args.iterations, |iter| {
            let id =
                i32::try_from((iter % row_count) + 1).map_err(|_| Error::config("row index exceeds INT4 range"))?;
            let _updated = db.execute_params("UPDATE t_bench SET val = val + 1 WHERE id = $1", &[Value::Int4(id)])?;
            Ok(())
        })?);
    }

    if suite.include_scan() {
        workloads.push(measure_workload("analytical_agg_scan", args.iterations, |_| {
            let _rows = db.query_params("SELECT SUM(val), COUNT(*) FROM t_bench WHERE grp >= 10", &[])?;
            Ok(())
        })?);

        workloads.push(measure_workload("ordered_topk", args.iterations, |_| {
            let _rows = db.query_params("SELECT id, val FROM t_bench ORDER BY id DESC LIMIT 10", &[])?;
            Ok(())
        })?);
    }

    if suite.include_plpgsql() {
        workloads.push(measure_workload("plpgsql_loop_1k", args.iterations, |_| {
            let _affected = db.execute(PLPGSQL_LOOP_SQL)?;
            Ok(())
        })?);
    }

    Ok(CliBenchReport {
        mode: if args.memory {
            "memory".to_string()
        } else {
            "disk".to_string()
        },
        rows: args.rows,
        iterations: args.iterations,
        suite: args.suite.to_ascii_lowercase(),
        seed_ms,
        workloads,
    })
}

/// Run the built-in micro-benchmark suite and print results in `text` or `json` format.
pub fn run_cli_bench(args: &CliBenchArgs) -> Result<()> {
    let report = execute_cli_bench(args)?;

    if args.format.eq_ignore_ascii_case("json") {
        let json = serde_json::to_string_pretty(&report)
            .map_err(|e| Error::config(format!("failed to serialize benchmark report: {e}")))?;
        println!("{json}");
        return Ok(());
    }

    println!(
        "HeliosDB Nano Bench (mode={}, rows={}, iterations={}, suite={}, seed={:.2} ms)",
        report.mode, report.rows, report.iterations, report.suite, report.seed_ms
    );
    println!("{}", "-".repeat(92));
    println!(
        "{:<22} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10}",
        "Workload", "ops/sec", "min(ms)", "p50(ms)", "p95(ms)", "p99(ms)", "max(ms)"
    );
    println!("{}", "-".repeat(92));
    for item in &report.workloads {
        println!(
            "{:<22} {:>10.1} {:>10.3} {:>10.3} {:>10.3} {:>10.3} {:>10.3}",
            item.name, item.ops_per_sec, item.min_ms, item.p50_ms, item.p95_ms, item.p99_ms, item.max_ms
        );
    }
    Ok(())
}

/// Render copy-paste developer quickstart snippets for `.env`, `psql`, Prisma,
/// Drizzle, Python `psycopg`, and the HeliosDB Nano MCP server.
pub fn render_dev_quickstart(data_dir: &Path, pg_port: u16) -> String {
    let dir = data_dir.display();
    let url = format!("postgresql://heliosdb:heliosdb@127.0.0.1:{pg_port}/postgres");
    format!(
        "\
# .env
DATABASE_URL={url}

# psql
psql \"{url}\"

# Prisma (schema.prisma)
datasource db {{
  provider = \"postgresql\"
  url      = env(\"DATABASE_URL\")
}}

# Drizzle (Node / TypeScript)
import {{ drizzle }} from \"drizzle-orm/node-postgres\";
const db = drizzle(process.env.DATABASE_URL!);

# Python (psycopg)
import psycopg
with psycopg.connect(\"{url}\") as conn:
    print(conn.execute(\"SELECT 1\").fetchone())

# MCP CLI
heliosdb-nano mcp serve --data-dir {dir} --role <role>
"
    )
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

    use super::*;

    #[test]
    fn inspect_doctor_reports_expected_checks() {
        let temp = TempDir::new().unwrap();
        let data_dir = temp.path();
        fs::write(data_dir.join("CURRENT"), b"MANIFEST-000001\n").unwrap();
        fs::write(data_dir.join("000003.log"), b"").unwrap();
        fs::write(data_dir.join(ADMIN_SOCKET_FILE), b"").unwrap();

        let cfg_path = data_dir.join("heliosdb.toml");
        fs::write(
            &cfg_path,
            "[storage]\nwal_sync_mode = \"group_commit\"\ndurable_commit = false\n[server]\nmax_connections = 128\n",
        )
        .unwrap();

        let args = DoctorArgs {
            data_dir: Some(data_dir.to_path_buf()),
            config: Some(cfg_path),
            pg_port: 5432,
            format: "json".to_string(),
        };

        let report = inspect_doctor(&args);
        assert_eq!(report.checks.len(), 5);
        assert_eq!(report.checks[0].name, "cpu_threads");
        assert_eq!(report.checks[0].status, "ok");
        assert_eq!(report.checks[1].name, "open_files_limit");
        assert_eq!(report.checks[2].name, "data_directory");
        assert_eq!(report.checks[2].status, "ok");
        assert!(report.checks[2].detail.contains("writable=true"));
        assert!(report.checks[2].detail.contains("rocksdb_store=true"));
        assert!(report.checks[2].detail.contains("rocksdb_wal=true"));
        assert!(report.checks[2].detail.contains("admin_socket=true"));
        assert_eq!(report.checks[3].name, "config_and_durability");
        assert_eq!(report.checks[3].status, "ok");
        assert!(report.checks[3].detail.contains("wal_sync_mode=group_commit"));
        assert!(report.checks[3].detail.contains("server.max_connections=128"));
        assert_eq!(report.checks[4].name, "pg_wire_port");
        assert!(["ok", "warn", "error"].contains(&report.overall.as_str()));

        run_doctor(&args).unwrap();
    }

    #[test]
    fn run_cli_bench_memory_json_succeeds() {
        let args = CliBenchArgs {
            data_dir: None,
            memory: true,
            rows: 100,
            iterations: 10,
            suite: "all".to_string(),
            format: "json".to_string(),
        };

        let report = execute_cli_bench(&args).unwrap();
        assert_eq!(report.mode, "memory");
        assert_eq!(report.rows, 100);
        assert_eq!(report.iterations, 10);
        assert_eq!(report.workloads.len(), 5);
        for wl in &report.workloads {
            assert_eq!(wl.iterations, 10);
            assert!(wl.ops_per_sec >= 0.0);
            assert!(wl.min_ms <= wl.p50_ms);
            assert!(wl.p50_ms <= wl.p95_ms);
            assert!(wl.p95_ms <= wl.p99_ms);
            assert!(wl.p99_ms <= wl.max_ms);
        }

        run_cli_bench(&args).unwrap();
    }

    #[test]
    fn render_dev_quickstart_includes_all_ecosystems() {
        let rendered = render_dev_quickstart(Path::new("/var/lib/heliosdb"), 5433);
        assert!(rendered.contains("DATABASE_URL=postgresql://heliosdb:heliosdb@127.0.0.1:5433/postgres"));
        assert!(rendered.contains("psql \"postgresql://heliosdb:heliosdb@127.0.0.1:5433/postgres\""));
        assert!(rendered.contains("datasource db"));
        assert!(rendered.contains("drizzle-orm/node-postgres"));
        assert!(rendered.contains("import psycopg"));
        assert!(rendered.contains("heliosdb-nano mcp serve --data-dir /var/lib/heliosdb --role <role>"));
    }
}
