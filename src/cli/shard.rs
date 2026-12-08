//! Minimal-configuration cluster sharding CLI (`heliosdb-nano shard <verb>`).
//!
//! Orchestrates local multi-shard HeliosDB Nano clusters with almost no manual
//! boilerplate:
//! - `shard init`: provisions nodes, token file, configs, daemons, and even
//!   16,384-slot partitioning (`0..=16383`).
//! - `shard up` / `shard down` / `shard status`: lifecycle & live slot/row view.
//! - `shard table`: registers a sharded/reference/local table (auto-detecting
//!   single or composite `PRIMARY KEY` columns in declared `pg_index.indkey`
//!   order when `--key` is omitted) and propagates DDL/indexes across peers.
//! - `shard add` / `shard rebalance` / `shard remove --yes`: live 5-step
//!   zero-loss online slot-range migration across running nodes.

use crate::admin::client::{locate, AdminClient, AdminLocator, AdminRows};
use crate::admin::BOOTSTRAP_SUPERUSER;
use crate::cli::admin::format_rows;
use crate::shard::hash::SLOT_COUNT;
use clap::{Arg, ArgAction, ArgMatches, Command};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command as ProcessCommand;
use std::time::{Duration, Instant};

const DEFAULT_CLUSTER_DIR: &str = "./helios-cluster";
const DEFAULT_LISTEN_HOST: &str = "127.0.0.1";
const DEFAULT_BASE_PORT: &str = "15432";
const CLUSTER_MANIFEST_FILE: &str = "cluster.toml";
const MOVE_TOKEN_FILE: &str = "move.token";
const NODE_CONFIG_FILE: &str = "heliosdb.toml";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(20);
const MOVE_CATCHUP_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ClusterManifest {
    cluster_id: String,
    listen_host: String,
    auth: String,
    token_file: PathBuf,
    shards: Vec<ShardEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ShardEntry {
    shard_id: String,
    sql_port: u16,
    move_port: u16,
    data_dir: PathBuf,
    config_path: PathBuf,
    pid_file: PathBuf,
}

#[derive(Debug, Serialize)]
struct NodeConfigDoc {
    storage: NodeStorageConfig,
    server: NodeServerConfig,
    shard: NodeShardConfig,
}

#[derive(Debug, Serialize)]
struct NodeStorageConfig {
    path: PathBuf,
    memory_only: bool,
}

#[derive(Debug, Serialize)]
struct NodeServerConfig {
    listen_addr: String,
    port: u16,
}

#[derive(Debug, Serialize)]
struct NodeShardConfig {
    cluster_id: String,
    shard_id: String,
    move_listen: String,
    move_token_file: PathBuf,
    drop_retention_secs: u64,
    peers: Vec<NodePeerConfig>,
}

#[derive(Debug, Serialize)]
struct NodePeerConfig {
    shard_id: String,
    sql_addr: String,
    move_addr: String,
}

/// Extra cluster orchestration subcommands mounted under `heliosdb-nano shard`.
pub fn cluster_subcommands() -> Vec<Command> {
    vec![
        Command::new("init")
            .about("Initialize a multi-shard local cluster with even 16,384-slot ownership")
            .arg(
                Arg::new("shards")
                    .long("shards")
                    .value_name("N")
                    .default_value("2")
                    .help("Number of initial shards (1..=64)"),
            )
            .arg(dir_arg())
            .arg(
                Arg::new("listen")
                    .long("listen")
                    .value_name("HOST")
                    .default_value(DEFAULT_LISTEN_HOST)
                    .help("Listen address for shard SQL and move listeners"),
            )
            .arg(
                Arg::new("base-port")
                    .long("base-port")
                    .value_name("PORT")
                    .default_value(DEFAULT_BASE_PORT)
                    .help("Base port (0 selects free ephemeral ports automatically)"),
            )
            .arg(
                Arg::new("no-start")
                    .long("no-start")
                    .action(ArgAction::SetTrue)
                    .help("Generate config files without starting shard daemons"),
            )
            .arg(format_arg()),
        Command::new("up")
            .about("Start stopped shard daemons in an initialized cluster")
            .arg(dir_arg())
            .arg(format_arg()),
        Command::new("down")
            .about("Stop all running shard daemons in the cluster")
            .arg(dir_arg())
            .arg(
                Arg::new("force")
                    .long("force")
                    .action(ArgAction::SetTrue)
                    .help("Pass --force when stopping shard daemons"),
            )
            .arg(format_arg()),
        Command::new("status")
            .about("Show live shard status, slot ownership, row counts, and moves")
            .arg(dir_arg())
            .arg(format_arg()),
        Command::new("table")
            .about("Register and propagate a sharded, reference, or local table across all shards")
            .arg(
                Arg::new("table")
                    .value_name("TABLE")
                    .required(true)
                    .help("Table name (optionally schema-qualified, e.g. public.orders)"),
            )
            .arg(dir_arg())
            .arg(
                Arg::new("key")
                    .long("key")
                    .value_name("COLS")
                    .help("Comma-separated shard key columns (defaults to PRIMARY KEY columns)"),
            )
            .arg(
                Arg::new("reference")
                    .long("reference")
                    .action(ArgAction::SetTrue)
                    .help("Mark table as SHARD REFERENCE instead of hash-sharded"),
            )
            .arg(
                Arg::new("local")
                    .long("local")
                    .action(ArgAction::SetTrue)
                    .help("Mark table as SHARD LOCAL instead of hash-sharded"),
            )
            .arg(format_arg()),
        Command::new("add")
            .about("Add a new shard to the cluster and optionally rebalance slots online")
            .arg(
                Arg::new("shard_id")
                    .value_name("SHARD_ID")
                    .required(false)
                    .help("New shard ID (defaults to next shard-<n>)"),
            )
            .arg(dir_arg())
            .arg(
                Arg::new("port")
                    .long("port")
                    .value_name("PORT")
                    .default_value("0")
                    .help("Base SQL port for the new shard (0 allocates ephemeral ports)"),
            )
            .arg(
                Arg::new("no-rebalance")
                    .long("no-rebalance")
                    .action(ArgAction::SetTrue)
                    .help("Join with an empty slot map instead of rebalancing slots automatically"),
            )
            .arg(format_arg()),
        Command::new("rebalance")
            .about("Online-rebalance the 16,384 hash slots evenly across all shards")
            .arg(dir_arg())
            .arg(format_arg()),
        Command::new("remove")
            .about("Drain all owned slots from a shard online and remove it from the cluster")
            .arg(
                Arg::new("shard_id")
                    .value_name("SHARD_ID")
                    .required(true)
                    .help("Shard ID to drain and remove"),
            )
            .arg(dir_arg())
            .arg(
                Arg::new("yes")
                    .long("yes")
                    .short('y')
                    .action(ArgAction::SetTrue)
                    .help("Confirm removing the shard from the cluster"),
            )
            .arg(format_arg()),
    ]
}

fn dir_arg() -> Arg {
    Arg::new("dir")
        .long("dir")
        .short('d')
        .value_name("DIR")
        .default_value(DEFAULT_CLUSTER_DIR)
        .help("Cluster workspace directory")
}

fn format_arg() -> Arg {
    Arg::new("format")
        .long("format")
        .value_parser(["table", "json", "csv"])
        .default_value("table")
        .help("Output format")
}

/// Dispatch one of the cluster verbs mounted under `heliosdb-nano shard`.
/// Returns `None` if `verb` is a regular admin-table verb (`identity`, `map`, ...).
pub fn try_run_cluster_verb(verb: &str, matches: &ArgMatches) -> Option<i32> {
    let result = match verb {
        "init" => cmd_init(matches),
        "up" => cmd_up(matches),
        "down" => cmd_down(matches),
        "status" => cmd_status(matches),
        "table" => cmd_table(matches),
        "add" => cmd_add(matches),
        "rebalance" => cmd_rebalance(matches),
        "remove" => cmd_remove(matches),
        _ => return None,
    };
    Some(match result {
        Ok(rows) => {
            let format = matches
                .get_one::<String>("format")
                .map(String::as_str)
                .unwrap_or("table");
            println!("{}", format_rows(&rows, format));
            0
        }
        Err(err) => {
            eprintln!("error: {err}");
            1
        }
    })
}

fn match_dir(matches: &ArgMatches) -> Result<PathBuf, String> {
    let raw = matches
        .get_one::<String>("dir")
        .map(String::as_str)
        .unwrap_or(DEFAULT_CLUSTER_DIR);
    Ok(PathBuf::from(raw))
}

fn manifest_path(cluster_dir: &Path) -> PathBuf {
    cluster_dir.join(CLUSTER_MANIFEST_FILE)
}

fn load_manifest(cluster_dir: &Path) -> Result<(PathBuf, ClusterManifest), String> {
    let canonical = std::fs::canonicalize(cluster_dir)
        .map_err(|e| format!("cannot access cluster directory {}: {e}", cluster_dir.display()))?;
    let path = manifest_path(&canonical);
    let text =
        std::fs::read_to_string(&path).map_err(|e| format!("cannot read cluster manifest {}: {e}", path.display()))?;
    let manifest: ClusterManifest =
        toml::from_str(&text).map_err(|e| format!("invalid cluster manifest {}: {e}", path.display()))?;
    Ok((canonical, manifest))
}

fn save_manifest(cluster_dir: &Path, manifest: &ClusterManifest) -> Result<(), String> {
    let text = toml::to_string_pretty(manifest).map_err(|e| format!("failed to serialize cluster manifest: {e}"))?;
    std::fs::write(manifest_path(cluster_dir), text).map_err(|e| format!("failed to write cluster manifest: {e}"))
}

fn write_move_token(path: &Path) -> Result<(), String> {
    let mut token = [0_u8; 32];
    let u1 = *uuid::Uuid::new_v4().as_bytes();
    let u2 = *uuid::Uuid::new_v4().as_bytes();
    if let Some(first) = token.get_mut(..16) {
        first.copy_from_slice(&u1);
    }
    if let Some(second) = token.get_mut(16..) {
        second.copy_from_slice(&u2);
    }
    std::fs::write(path, token).map_err(|e| format!("failed to write move token {}: {e}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .map_err(|e| format!("failed to chmod move token {}: {e}", path.display()))?;
    }
    Ok(())
}

fn allocate_ephemeral_ports(host: &str, count: usize) -> Result<Vec<u16>, String> {
    let mut listeners = Vec::with_capacity(count);
    let mut ports = Vec::with_capacity(count);
    let mut seen = HashSet::with_capacity(count);
    while ports.len() < count {
        let listener =
            TcpListener::bind((host, 0)).map_err(|e| format!("failed to allocate ephemeral port on {host}: {e}"))?;
        let port = listener
            .local_addr()
            .map_err(|e| format!("failed to read allocated local address: {e}"))?
            .port();
        if seen.insert(port) {
            ports.push(port);
            listeners.push(listener);
        }
    }
    drop(listeners);
    Ok(ports)
}

fn make_shard_entry(cluster_dir: &Path, shard_id: &str, sql_port: u16, move_port: u16) -> Result<ShardEntry, String> {
    let shard_dir = cluster_dir.join("shards").join(shard_id);
    let data_dir = shard_dir.join("data");
    std::fs::create_dir_all(&data_dir)
        .map_err(|e| format!("failed to create shard directory {}: {e}", data_dir.display()))?;
    Ok(ShardEntry {
        shard_id: shard_id.to_string(),
        sql_port,
        move_port,
        data_dir,
        config_path: shard_dir.join(NODE_CONFIG_FILE),
        pid_file: shard_dir.join("heliosdb.pid"),
    })
}

fn rewrite_all_node_configs(manifest: &ClusterManifest) -> Result<(), String> {
    for shard in &manifest.shards {
        let peers = manifest
            .shards
            .iter()
            .filter(|peer| peer.shard_id != shard.shard_id)
            .map(|peer| NodePeerConfig {
                shard_id: peer.shard_id.clone(),
                sql_addr: format!("{}:{}", manifest.listen_host, peer.sql_port),
                move_addr: format!("{}:{}", manifest.listen_host, peer.move_port),
            })
            .collect();
        let doc = NodeConfigDoc {
            storage: NodeStorageConfig {
                path: shard.data_dir.clone(),
                memory_only: false,
            },
            server: NodeServerConfig {
                listen_addr: manifest.listen_host.clone(),
                port: shard.sql_port,
            },
            shard: NodeShardConfig {
                cluster_id: manifest.cluster_id.clone(),
                shard_id: shard.shard_id.clone(),
                move_listen: format!("{}:{}", manifest.listen_host, shard.move_port),
                move_token_file: manifest.token_file.clone(),
                drop_retention_secs: 60,
                peers,
            },
        };
        let toml_text = toml::to_string_pretty(&doc)
            .map_err(|e| format!("failed to serialize config for {}: {e}", shard.shard_id))?;
        std::fs::write(&shard.config_path, toml_text)
            .map_err(|e| format!("failed to write node config {}: {e}", shard.config_path.display()))?;
    }
    Ok(())
}

fn even_slot_ranges(total_slots: u16, shard_count: usize) -> Vec<(u16, u16)> {
    if shard_count == 0 || total_slots == 0 {
        return Vec::new();
    }
    let total = usize::from(total_slots);
    let base = total / shard_count;
    let rem = total % shard_count;
    let mut ranges = Vec::with_capacity(shard_count);
    let mut cursor = 0usize;
    for i in 0..shard_count {
        let len = base + usize::from(i < rem);
        if len > 0 {
            let first = cursor as u16;
            let last = (cursor + len - 1) as u16;
            ranges.push((first, last));
            cursor += len;
        }
    }
    ranges
}

fn target_slot_counts(total_slots: u16, shard_count: usize) -> Vec<usize> {
    even_slot_ranges(total_slots, shard_count)
        .into_iter()
        .map(|(lo, hi)| usize::from(hi - lo) + 1)
        .collect()
}

fn connect_shard_admin(shard: &ShardEntry) -> Result<AdminClient, String> {
    let endpoint = locate(AdminLocator::DataDir(&shard.data_dir))
        .map_err(|e| format!("cannot locate admin socket for {}: {e}", shard.shard_id))?;
    if !endpoint.listening {
        return Err(format!("shard {} is not running", shard.shard_id));
    }
    let client = AdminClient::connect(&endpoint.socket, BOOTSTRAP_SUPERUSER)
        .map_err(|e| format!("cannot connect to shard {}: {e}", shard.shard_id))?;
    client
        .set_read_timeout(Some(MOVE_CATCHUP_TIMEOUT))
        .map_err(|e| format!("failed to configure timeout for {}: {e}", shard.shard_id))?;
    Ok(client)
}

fn is_shard_running(shard: &ShardEntry) -> bool {
    locate(AdminLocator::DataDir(&shard.data_dir)).is_ok_and(|ep| ep.listening)
}

fn start_shard_daemon(manifest: &ClusterManifest, shard: &ShardEntry) -> Result<(), String> {
    if is_shard_running(shard) {
        return Ok(());
    }
    let exe = std::env::current_exe().map_err(|e| format!("cannot resolve executable path: {e}"))?;
    let output = ProcessCommand::new(&exe)
        .arg("start")
        .arg("--daemon")
        .arg("--data-dir")
        .arg(&shard.data_dir)
        .arg("--config")
        .arg(&shard.config_path)
        .arg("--listen")
        .arg(&manifest.listen_host)
        .arg("--port")
        .arg(shard.sql_port.to_string())
        .arg("--http-port")
        .arg("0")
        .arg("--auth")
        .arg(&manifest.auth)
        .arg("--pid-file")
        .arg(&shard.pid_file)
        .env_remove("HELIOSDB_NANO_READY_FILE")
        .env_remove("HELIOSDB_PASSWORD")
        .output()
        .map_err(|e| format!("failed to launch shard {}: {e}", shard.shard_id))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        return Err(format!(
            "shard {} failed to start (exit {:?}): {} {}",
            shard.shard_id,
            output.status.code(),
            stderr.trim(),
            stdout.trim()
        ));
    }

    let deadline = Instant::now() + STARTUP_TIMEOUT;
    loop {
        if let Ok(mut client) = connect_shard_admin(shard) {
            if client.simple_query("SELECT 1").is_ok() {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for shard {} to answer on its admin socket",
                shard.shard_id
            ));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn stop_shard_daemon(shard: &ShardEntry, force: bool) -> Result<bool, String> {
    if !is_shard_running(shard) && !shard.pid_file.exists() {
        return Ok(false);
    }
    let exe = std::env::current_exe().map_err(|e| format!("cannot resolve executable path: {e}"))?;
    let mut cmd = ProcessCommand::new(&exe);
    cmd.arg("stop")
        .arg("--pid-file")
        .arg(&shard.pid_file)
        .arg("--data-dir")
        .arg(&shard.data_dir)
        .arg("--timeout")
        .arg("30");
    if force {
        cmd.arg("--force");
    }
    let output = cmd
        .output()
        .map_err(|e| format!("failed to stop shard {}: {e}", shard.shard_id))?;
    if !output.status.success() && is_shard_running(shard) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("failed to stop shard {}: {}", shard.shard_id, stderr.trim()));
    }
    Ok(true)
}

fn query_shard(shard: &ShardEntry, sql: &str) -> Result<AdminRows, String> {
    let mut client = connect_shard_admin(shard)?;
    client
        .simple_query(sql)
        .map_err(|e| format!("query on {} failed ({sql}): {e}", shard.shard_id))
}

fn initialize_slot_ownership_if_empty(shards: &[ShardEntry]) -> Result<bool, String> {
    let mut any_nonzero = false;
    for shard in shards {
        let rows = query_shard(shard, "SELECT shard_map_version FROM hdb_shard_identity")?;
        let ver = rows
            .first("shard_map_version")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        if ver > 0 {
            any_nonzero = true;
        }
    }
    if any_nonzero {
        return Ok(false);
    }
    let ranges = even_slot_ranges(SLOT_COUNT, shards.len());
    for (shard, (lo, hi)) in shards.iter().zip(ranges.iter()) {
        query_shard(shard, &format!("ALTER SHARD MAP SET VERSION 1 OWNED ({lo}..={hi})"))?;
    }
    Ok(true)
}

fn cmd_init(matches: &ArgMatches) -> Result<AdminRows, String> {
    let raw_shards = matches.get_one::<String>("shards").map(String::as_str).unwrap_or("2");
    let shard_count: usize = raw_shards
        .parse()
        .map_err(|_| format!("invalid --shards count {raw_shards:?}"))?;
    if !(1..=64).contains(&shard_count) {
        return Err(format!("--shards must be between 1 and 64, got {shard_count}"));
    }
    let host = matches
        .get_one::<String>("listen")
        .map(String::as_str)
        .unwrap_or(DEFAULT_LISTEN_HOST)
        .to_string();
    let base_port_raw = matches
        .get_one::<String>("base-port")
        .map(String::as_str)
        .unwrap_or(DEFAULT_BASE_PORT);
    let base_port: u16 = base_port_raw
        .parse()
        .map_err(|_| format!("invalid --base-port {base_port_raw:?}"))?;
    let no_start = matches.get_flag("no-start");

    let dir_raw = match_dir(matches)?;
    if manifest_path(&dir_raw).exists() {
        return Err(format!(
            "cluster manifest already exists at {}",
            manifest_path(&dir_raw).display()
        ));
    }
    std::fs::create_dir_all(&dir_raw)
        .map_err(|e| format!("failed to create cluster directory {}: {e}", dir_raw.display()))?;
    let cluster_dir =
        std::fs::canonicalize(&dir_raw).map_err(|e| format!("failed to canonicalize {}: {e}", dir_raw.display()))?;

    let token_file = cluster_dir.join(MOVE_TOKEN_FILE);
    write_move_token(&token_file)?;

    let ports = if base_port == 0 {
        allocate_ephemeral_ports(&host, shard_count * 2)?
    } else {
        let mut out = Vec::with_capacity(shard_count * 2);
        for i in 0..(shard_count * 2) {
            let offset = u16::try_from(i).map_err(|_| "port offset overflow".to_string())?;
            let port = base_port
                .checked_add(offset)
                .ok_or_else(|| "base-port range overflows u16".to_string())?;
            out.push(port);
        }
        out
    };

    let mut shards = Vec::with_capacity(shard_count);
    for i in 0..shard_count {
        let shard_id = format!("shard-{}", i + 1);
        let sql_port = ports
            .get(i * 2)
            .copied()
            .ok_or_else(|| "missing allocated SQL port".to_string())?;
        let move_port = ports
            .get(i * 2 + 1)
            .copied()
            .ok_or_else(|| "missing allocated move port".to_string())?;
        shards.push(make_shard_entry(&cluster_dir, &shard_id, sql_port, move_port)?);
    }

    let manifest = ClusterManifest {
        cluster_id: uuid::Uuid::new_v4().to_string(),
        listen_host: host,
        auth: "trust".to_string(),
        token_file,
        shards,
    };
    rewrite_all_node_configs(&manifest)?;
    save_manifest(&cluster_dir, &manifest)?;

    if !no_start {
        for shard in &manifest.shards {
            start_shard_daemon(&manifest, shard)?;
        }
        initialize_slot_ownership_if_empty(&manifest.shards)?;
    }
    collect_status_rows(&manifest)
}

fn cmd_up(matches: &ArgMatches) -> Result<AdminRows, String> {
    let dir_raw = match_dir(matches)?;
    let (_, manifest) = load_manifest(&dir_raw)?;
    for shard in &manifest.shards {
        start_shard_daemon(&manifest, shard)?;
    }
    initialize_slot_ownership_if_empty(&manifest.shards)?;
    collect_status_rows(&manifest)
}

fn cmd_down(matches: &ArgMatches) -> Result<AdminRows, String> {
    let dir_raw = match_dir(matches)?;
    let (_, manifest) = load_manifest(&dir_raw)?;
    let force = matches.get_flag("force");
    let mut rows = Vec::with_capacity(manifest.shards.len());
    let mut first_err: Option<String> = None;
    for shard in manifest.shards.iter().rev() {
        match stop_shard_daemon(shard, force) {
            Ok(was_stopped) => {
                rows.push(vec![
                    Some(shard.shard_id.clone()),
                    Some(if was_stopped {
                        "stopped".to_string()
                    } else {
                        "already_stopped".to_string()
                    }),
                ]);
            }
            Err(e) => {
                rows.push(vec![Some(shard.shard_id.clone()), Some(format!("error: {e}"))]);
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
    }
    if let Some(err) = first_err {
        return Err(err);
    }
    Ok(AdminRows {
        columns: vec!["shard_id".to_string(), "state".to_string()],
        types: vec![25, 25],
        rows,
        tag: Some(format!("DOWN {}", manifest.shards.len())),
        notices: Vec::new(),
    })
}

fn cmd_status(matches: &ArgMatches) -> Result<AdminRows, String> {
    let dir_raw = match_dir(matches)?;
    let (_, manifest) = load_manifest(&dir_raw)?;
    collect_status_rows(&manifest)
}

fn collect_status_rows(manifest: &ClusterManifest) -> Result<AdminRows, String> {
    let mut rows = Vec::with_capacity(manifest.shards.len());
    for shard in &manifest.shards {
        let sql_addr = format!("{}:{}", manifest.listen_host, shard.sql_port);
        let move_addr = format!("{}:{}", manifest.listen_host, shard.move_port);
        if !is_shard_running(shard) {
            rows.push(vec![
                Some(shard.shard_id.clone()),
                Some(sql_addr),
                Some(move_addr),
                Some("down".to_string()),
                Some("-".to_string()),
                Some("0".to_string()),
                Some(String::new()),
                Some("0".to_string()),
                Some("0".to_string()),
            ]);
            continue;
        }
        let mut client = connect_shard_admin(shard)?;
        let ident = client
            .simple_query("SELECT shard_map_version FROM hdb_shard_identity")
            .map_err(|e| format!("failed to query identity on {}: {e}", shard.shard_id))?;
        let map_version = ident.first("shard_map_version").unwrap_or("0").to_string();
        let shard_rows = client
            .simple_query("SELECT first_slot, last_slot, slot_count, state, rows FROM hdb_shards ORDER BY first_slot")
            .map_err(|e| format!("failed to query hdb_shards on {}: {e}", shard.shard_id))?;

        let mut owned_slots = 0_i64;
        let mut total_rows = 0_i64;
        let mut range_labels = Vec::new();
        for row in &shard_rows.rows {
            let state = row.get(3).and_then(|v| v.as_deref()).unwrap_or("");
            if state == "owned" {
                let first = row.first().and_then(|v| v.as_deref()).unwrap_or("0");
                let last = row.get(1).and_then(|v| v.as_deref()).unwrap_or("0");
                let count = row
                    .get(2)
                    .and_then(|v| v.as_deref())
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                let nrows = row
                    .get(4)
                    .and_then(|v| v.as_deref())
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                owned_slots += count;
                total_rows += nrows;
                range_labels.push(format!("{first}..={last}"));
            }
        }
        let moves = client
            .simple_query(
                "SELECT state FROM hdb_shard_moves WHERE state IN ('copying', 'catching_up', 'prepared', 'exporting', 'handover', 'dropping')",
            )
            .map_err(|e| format!("failed to query moves on {}: {e}", shard.shard_id))?;
        rows.push(vec![
            Some(shard.shard_id.clone()),
            Some(sql_addr),
            Some(move_addr),
            Some("up".to_string()),
            Some(map_version),
            Some(owned_slots.to_string()),
            Some(range_labels.join(",")),
            Some(total_rows.to_string()),
            Some(moves.rows.len().to_string()),
        ]);
    }
    Ok(AdminRows {
        columns: vec![
            "shard_id".to_string(),
            "sql_addr".to_string(),
            "move_addr".to_string(),
            "state".to_string(),
            "map_version".to_string(),
            "owned_slots".to_string(),
            "owned_ranges".to_string(),
            "rows".to_string(),
            "active_moves".to_string(),
        ],
        types: vec![25, 25, 25, 25, 20, 20, 25, 20, 20],
        rows,
        tag: Some(format!("STATUS {}", manifest.shards.len())),
        notices: Vec::new(),
    })
}

fn split_table_name(raw: &str) -> Result<(String, String), String> {
    let clean = raw.trim().trim_matches('"');
    if clean.is_empty() {
        return Err("table name cannot be empty".to_string());
    }
    if let Some((schema, bare)) = clean.split_once('.') {
        let s = schema.trim().trim_matches('"');
        let b = bare.trim().trim_matches('"');
        if s.is_empty() || b.is_empty() || b.contains('.') {
            return Err(format!("invalid table name {raw:?}"));
        }
        Ok((s.to_string(), b.to_string()))
    } else {
        Ok(("public".to_string(), clean.to_string()))
    }
}

fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn escape_literal(lit: &str) -> String {
    lit.replace('\'', "''")
}

fn sql_type_from_info_schema(data_type: &str, udt_name: &str) -> String {
    let dt = data_type.trim();
    if let Some(inner) = dt.strip_prefix("Varchar(Some(").and_then(|s| s.strip_suffix("))")) {
        return format!("VARCHAR({inner})");
    }
    if dt == "Varchar(None)" {
        return "VARCHAR".to_string();
    }
    if let Some(inner) = dt.strip_prefix("Char(Some(").and_then(|s| s.strip_suffix("))")) {
        return format!("CHAR({inner})");
    }
    if dt == "Char(None)" {
        return "CHAR(1)".to_string();
    }
    if let Some(inner) = dt.strip_prefix("Vector(Some(").and_then(|s| s.strip_suffix("))")) {
        return format!("VECTOR({inner})");
    }
    if let Some(elem) = udt_name.strip_prefix('_') {
        return format!("{}[]", sql_type_from_info_schema("", elem));
    }
    match udt_name.to_ascii_lowercase().as_str() {
        "bool" => "BOOLEAN".to_string(),
        "int2" => "SMALLINT".to_string(),
        "int4" => "INTEGER".to_string(),
        "int8" => "BIGINT".to_string(),
        "float4" => "REAL".to_string(),
        "float8" => "DOUBLE PRECISION".to_string(),
        "numeric" => "NUMERIC".to_string(),
        "text" => "TEXT".to_string(),
        "varchar" => "VARCHAR".to_string(),
        "bpchar" => "CHAR(1)".to_string(),
        "bytea" => "BYTEA".to_string(),
        "date" => "DATE".to_string(),
        "time" => "TIME".to_string(),
        "timestamp" => "TIMESTAMP".to_string(),
        "timestamptz" => "TIMESTAMPTZ".to_string(),
        "interval" => "INTERVAL".to_string(),
        "uuid" => "UUID".to_string(),
        "json" => "JSON".to_string(),
        "jsonb" => "JSONB".to_string(),
        "tsvector" => "TSVECTOR".to_string(),
        "tsquery" => "TSQUERY".to_string(),
        other if !other.is_empty() => other.to_ascii_uppercase(),
        _ => "TEXT".to_string(),
    }
}

fn find_table_oid(client: &mut AdminClient, schema: &str, table: &str) -> Result<Option<String>, String> {
    let sql = format!(
        "SELECT c.oid FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid \
         WHERE n.nspname = '{}' AND c.relname = '{}' AND c.relkind IN ('r', 'p')",
        escape_literal(schema),
        escape_literal(table)
    );
    let rows = client
        .simple_query(&sql)
        .map_err(|e| format!("failed to inspect catalog for {schema}.{table}: {e}"))?;
    Ok(rows.first("oid").map(str::to_string))
}

fn detect_pk_columns(client: &mut AdminClient, oid: &str) -> Result<(Vec<String>, Option<String>), String> {
    let idx_sql = format!(
        "SELECT i.indkey, c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
         WHERE i.indrelid = {oid} AND i.indisprimary = true"
    );
    let idx_rows = client
        .simple_query(&idx_sql)
        .map_err(|e| format!("failed to inspect pg_index for oid {oid}: {e}"))?;
    let Some(indkey) = idx_rows.first("indkey") else {
        return Ok((Vec::new(), None));
    };
    let pk_index_name = idx_rows.first("relname").map(str::to_string);

    let att_sql = format!("SELECT attnum, attname FROM pg_attribute WHERE attrelid = {oid} AND attisdropped = false");
    let att_rows = client
        .simple_query(&att_sql)
        .map_err(|e| format!("failed to inspect pg_attribute for oid {oid}: {e}"))?;
    let mut by_attnum = HashMap::new();
    for row in &att_rows.rows {
        if let (Some(Some(num)), Some(Some(name))) = (row.first(), row.get(1)) {
            by_attnum.insert(num.trim().to_string(), name.clone());
        }
    }
    let mut pk_cols = Vec::new();
    for attnum in indkey.split_whitespace() {
        let name = by_attnum
            .get(attnum)
            .ok_or_else(|| format!("primary key attribute #{attnum} missing from pg_attribute"))?;
        pk_cols.push(name.clone());
    }
    Ok((pk_cols, pk_index_name))
}

fn build_create_table_and_indexes_sql(
    client: &mut AdminClient,
    schema: &str,
    table: &str,
    pk_cols: &[String],
    pk_index_name: Option<&str>,
) -> Result<(String, Vec<String>), String> {
    let cols_sql = format!(
        "SELECT column_name, data_type, udt_name, is_nullable, column_default, is_identity \
         FROM information_schema.columns \
         WHERE table_schema = '{}' AND table_name = '{}' \
         ORDER BY ordinal_position",
        escape_literal(schema),
        escape_literal(table)
    );
    let col_rows = client
        .simple_query(&cols_sql)
        .map_err(|e| format!("failed to inspect columns of {schema}.{table}: {e}"))?;
    if col_rows.rows.is_empty() {
        return Err(format!("table {schema}.{table} has no visible columns"));
    }

    let mut defs = Vec::with_capacity(col_rows.rows.len() + 1);
    for row in &col_rows.rows {
        let col_name = row
            .first()
            .and_then(|v| v.as_deref())
            .ok_or_else(|| "missing column_name in information_schema.columns".to_string())?;
        let data_type = row.get(1).and_then(|v| v.as_deref()).unwrap_or("");
        let udt_name = row.get(2).and_then(|v| v.as_deref()).unwrap_or("text");
        let is_nullable = row.get(3).and_then(|v| v.as_deref()).unwrap_or("YES");
        let col_default = row.get(4).and_then(|v| v.as_deref());
        let is_identity = row.get(5).and_then(|v| v.as_deref()).unwrap_or("");

        let mut def = format!(
            "{} {}",
            quote_ident(col_name),
            sql_type_from_info_schema(data_type, udt_name)
        );
        if is_nullable.eq_ignore_ascii_case("NO") {
            def.push_str(" NOT NULL");
        }
        if is_identity.eq_ignore_ascii_case("YES") {
            def.push_str(" GENERATED BY DEFAULT AS IDENTITY");
        } else if let Some(expr) = col_default {
            if !expr.trim().is_empty() {
                def.push_str(&format!(" DEFAULT {expr}"));
            }
        }
        defs.push(def);
    }
    if !pk_cols.is_empty() {
        let quoted_pk: Vec<String> = pk_cols.iter().map(|c| quote_ident(c)).collect();
        defs.push(format!("PRIMARY KEY ({})", quoted_pk.join(", ")));
    }

    let qualified = format!("{}.{}", quote_ident(schema), quote_ident(table));
    let create_sql = format!("CREATE TABLE IF NOT EXISTS {qualified} ({})", defs.join(", "));

    let idx_sql = format!(
        "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = '{}' AND tablename = '{}'",
        escape_literal(schema),
        escape_literal(table)
    );
    let idx_rows = client
        .simple_query(&idx_sql)
        .map_err(|e| format!("failed to inspect indexes of {schema}.{table}: {e}"))?;
    let default_pk_name = format!("{table}_pkey");
    let mut indexes = Vec::new();
    for row in &idx_rows.rows {
        let idx_name = row.first().and_then(|v| v.as_deref()).unwrap_or("");
        let idx_def = row.get(1).and_then(|v| v.as_deref()).unwrap_or("");
        if idx_name == default_pk_name || pk_index_name.is_some_and(|p| p == idx_name) {
            continue;
        }
        if !idx_def.trim().is_empty() {
            indexes.push(idx_def.to_string());
        }
    }
    Ok((create_sql, indexes))
}

fn cmd_table(matches: &ArgMatches) -> Result<AdminRows, String> {
    let dir_raw = match_dir(matches)?;
    let (_, manifest) = load_manifest(&dir_raw)?;
    let raw_table = matches
        .get_one::<String>("table")
        .map(String::as_str)
        .ok_or_else(|| "missing table name".to_string())?;
    let (schema, bare) = split_table_name(raw_table)?;
    let key_arg = matches.get_one::<String>("key").map(String::as_str);
    let is_ref = matches.get_flag("reference");
    let is_local = matches.get_flag("local");

    let mode_count = usize::from(key_arg.is_some()) + usize::from(is_ref) + usize::from(is_local);
    if mode_count > 1 {
        return Err("--key, --reference, and --local are mutually exclusive".to_string());
    }

    for shard in &manifest.shards {
        if !is_shard_running(shard) {
            return Err(format!(
                "shard {} is down; run `heliosdb-nano shard up` first",
                shard.shard_id
            ));
        }
    }

    let mut source_idx = None;
    let mut source_oid = None;
    for (idx, shard) in manifest.shards.iter().enumerate() {
        let mut client = connect_shard_admin(shard)?;
        if let Some(oid) = find_table_oid(&mut client, &schema, &bare)? {
            source_idx = Some(idx);
            source_oid = Some(oid);
            break;
        }
    }
    let (Some(src_i), Some(oid)) = (source_idx, source_oid) else {
        return Err(format!("table {schema}.{bare} does not exist on any running shard"));
    };
    let src_shard = manifest
        .shards
        .get(src_i)
        .ok_or_else(|| "missing source shard entry".to_string())?;
    let mut src_client = connect_shard_admin(src_shard)?;
    let (pk_cols, pk_idx_name) = detect_pk_columns(&mut src_client, &oid)?;

    let (class_label, alter_clause, key_desc) = if is_ref {
        ("reference", "SET SHARD REFERENCE".to_string(), String::new())
    } else if is_local {
        ("local", "SET SHARD LOCAL".to_string(), String::new())
    } else {
        let key_cols: Vec<String> = if let Some(raw_keys) = key_arg {
            raw_keys
                .split(',')
                .map(|c| c.trim().trim_matches('"').to_string())
                .filter(|c| !c.is_empty())
                .collect()
        } else {
            if pk_cols.is_empty() {
                return Err(format!(
                    "table {schema}.{bare} has no PRIMARY KEY; specify --key <cols>, --reference, or --local"
                ));
            }
            pk_cols.clone()
        };
        if key_cols.is_empty() {
            return Err("--key cannot be empty".to_string());
        }
        let quoted: Vec<String> = key_cols.iter().map(|c| quote_ident(c)).collect();
        (
            "sharded",
            format!("SET SHARD KEY ({})", quoted.join(", ")),
            key_cols.join(","),
        )
    };

    let (create_sql, index_sqls) =
        build_create_table_and_indexes_sql(&mut src_client, &schema, &bare, &pk_cols, pk_idx_name.as_deref())?;
    let qualified = format!("{}.{}", quote_ident(&schema), quote_ident(&bare));
    let alter_sql = format!("ALTER TABLE {qualified} {alter_clause}");

    let mut rows = Vec::with_capacity(manifest.shards.len());
    for shard in &manifest.shards {
        let mut client = connect_shard_admin(shard)?;
        let existed = find_table_oid(&mut client, &schema, &bare)?.is_some();
        if !existed {
            if !schema.eq_ignore_ascii_case("public") {
                client
                    .simple_query(&format!("CREATE SCHEMA IF NOT EXISTS {}", quote_ident(&schema)))
                    .map_err(|e| format!("failed creating schema {schema} on {}: {e}", shard.shard_id))?;
            }
            client
                .simple_query(&create_sql)
                .map_err(|e| format!("failed propagating table {schema}.{bare} to {}: {e}", shard.shard_id))?;
            for idx_sql in &index_sqls {
                client
                    .simple_query(idx_sql)
                    .map_err(|e| format!("failed propagating index on {} ({idx_sql}): {e}", shard.shard_id))?;
            }
        }
        client
            .simple_query(&alter_sql)
            .map_err(|e| format!("failed configuring shard table on {}: {e}", shard.shard_id))?;
        rows.push(vec![
            Some(shard.shard_id.clone()),
            Some(format!("{schema}.{bare}")),
            Some(class_label.to_string()),
            Some(key_desc.clone()),
            Some(if existed {
                "configured".to_string()
            } else {
                "created_and_configured".to_string()
            }),
        ]);
    }

    Ok(AdminRows {
        columns: vec![
            "shard_id".to_string(),
            "table".to_string(),
            "class".to_string(),
            "shard_key".to_string(),
            "status".to_string(),
        ],
        types: vec![25, 25, 25, 25, 25],
        rows,
        tag: Some(format!("TABLE {}", manifest.shards.len())),
        notices: Vec::new(),
    })
}

fn load_owned_ranges(shard: &ShardEntry) -> Result<(u64, Vec<(u16, u16)>), String> {
    let mut client = connect_shard_admin(shard)?;
    let ident = client
        .simple_query("SELECT shard_map_version FROM hdb_shard_identity")
        .map_err(|e| format!("failed to query identity on {}: {e}", shard.shard_id))?;
    let version = ident
        .first("shard_map_version")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let moves = client
        .simple_query(
            "SELECT move_id, state FROM hdb_shard_moves WHERE state IN ('copying', 'catching_up', 'prepared', 'exporting', 'handover', 'dropping')",
        )
        .map_err(|e| format!("failed to query moves on {}: {e}", shard.shard_id))?;
    if !moves.rows.is_empty() {
        return Err(format!(
            "shard {} already has an active range move in progress",
            shard.shard_id
        ));
    }
    let rows = client
        .simple_query("SELECT first_slot, last_slot, state FROM hdb_shards WHERE state = 'owned' ORDER BY first_slot")
        .map_err(|e| format!("failed to query hdb_shards on {}: {e}", shard.shard_id))?;
    let mut ranges = Vec::with_capacity(rows.rows.len());
    for row in &rows.rows {
        let lo = row
            .first()
            .and_then(|v| v.as_deref())
            .and_then(|s| s.parse::<u16>().ok())
            .ok_or_else(|| format!("invalid first_slot from {}", shard.shard_id))?;
        let hi = row
            .get(1)
            .and_then(|v| v.as_deref())
            .and_then(|s| s.parse::<u16>().ok())
            .ok_or_else(|| format!("invalid last_slot from {}", shard.shard_id))?;
        ranges.push((lo, hi));
    }
    Ok((version, normalize_ranges(ranges)))
}

fn normalize_ranges(mut ranges: Vec<(u16, u16)>) -> Vec<(u16, u16)> {
    ranges.sort_unstable();
    let mut merged: Vec<(u16, u16)> = Vec::with_capacity(ranges.len());
    for (lo, hi) in ranges {
        if let Some(last) = merged.last_mut() {
            if lo <= last.1.saturating_add(1) {
                if hi > last.1 {
                    last.1 = hi;
                }
                continue;
            }
        }
        merged.push((lo, hi));
    }
    merged
}

fn total_slots_in_ranges(ranges: &[(u16, u16)]) -> usize {
    ranges.iter().map(|&(lo, hi)| usize::from(hi - lo) + 1).sum()
}

fn take_tail_subrange(ranges: &mut Vec<(u16, u16)>, want: usize) -> Option<(u16, u16)> {
    if want == 0 {
        return None;
    }
    let (lo, hi) = ranges.pop()?;
    let span = usize::from(hi.saturating_sub(lo)) + 1;
    let take = want.min(span);
    let move_lo = hi - u16::try_from(take - 1).ok()?;
    if move_lo > lo {
        ranges.push((lo, move_lo - 1));
    }
    Some((move_lo, hi))
}

fn wait_for_import_state(target: &ShardEntry, lo: u16, hi: u16, want_done: bool) -> Result<(), String> {
    let sql = format!(
        "SELECT state, pending_changes, last_error FROM hdb_shard_moves \
         WHERE side = 'target' AND first_slot = {lo} AND last_slot = {hi} \
         ORDER BY started_at DESC"
    );
    let deadline = Instant::now() + MOVE_CATCHUP_TIMEOUT;
    let mut last_seen = String::new();
    loop {
        let rows = query_shard(target, &sql)?;
        if let Some(first_row) = rows.rows.first() {
            let state = first_row.first().and_then(|v| v.as_deref()).unwrap_or("");
            let pend = first_row
                .get(1)
                .and_then(|v| v.as_deref())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let err = first_row.get(2).and_then(|v| v.as_deref()).unwrap_or("");
            last_seen = format!("state={state}, pending={pend}, err={err}");
            if state == "failed" || state == "aborted" {
                return Err(format!(
                    "import of range ({lo}, {hi}) on {} ended in state {state}: {err}",
                    target.shard_id
                ));
            }
            if want_done {
                if state == "done" {
                    return Ok(());
                }
            } else if (state == "catching_up" && pend <= 500) || state == "done" {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for import ({lo}, {hi}) on {} to reach {} (last_seen: {last_seen})",
                target.shard_id,
                if want_done { "done" } else { "catching_up" }
            ));
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// 5-step zero-loss online slot-range move from `donor` to `target`, followed
/// by donor cleanup (`DROP SHARD RANGE ... FORCE`) and bystander map updates.
fn execute_online_range_move(
    manifest: &ClusterManifest,
    donor: &ShardEntry,
    target: &ShardEntry,
    lo: u16,
    hi: u16,
    next_version: u64,
) -> Result<(), String> {
    let donor_move_addr = format!("{}:{}", manifest.listen_host, donor.move_port);
    query_shard(
        target,
        &format!(
            "IMPORT SHARD RANGE ({lo}, {hi}) FROM '{}'",
            escape_literal(&donor_move_addr)
        ),
    )?;
    wait_for_import_state(target, lo, hi, false)?;

    query_shard(
        donor,
        &format!(
            "EXPORT SHARD RANGE ({lo}, {hi}) TO '{}' FINALIZE VERSION {next_version} TIMEOUT 30000 VERIFY",
            escape_literal(&target.shard_id)
        ),
    )?;
    wait_for_import_state(target, lo, hi, true)?;

    query_shard(donor, &format!("DROP SHARD RANGE ({lo}, {hi}) FORCE"))?;

    let assign_sql = format!(
        "ALTER SHARD MAP SET VERSION {next_version} ASSIGN SLOTS {lo}..={hi} TO '{}'",
        escape_literal(&target.shard_id)
    );
    for peer in &manifest.shards {
        if peer.shard_id == donor.shard_id || peer.shard_id == target.shard_id {
            continue;
        }
        query_shard(peer, &assign_sql)?;
    }
    Ok(())
}

fn rebalance_cluster(manifest: &ClusterManifest) -> Result<(), String> {
    if manifest.shards.len() < 2 {
        return Ok(());
    }
    for shard in &manifest.shards {
        if !is_shard_running(shard) {
            return Err(format!(
                "shard {} is not running; start all shards before rebalancing",
                shard.shard_id
            ));
        }
    }

    let mut owned_by_shard = Vec::with_capacity(manifest.shards.len());
    let mut max_version = 0_u64;
    let mut total_owned = 0_usize;
    for shard in &manifest.shards {
        let (ver, ranges) = load_owned_ranges(shard)?;
        if ver > max_version {
            max_version = ver;
        }
        total_owned += total_slots_in_ranges(&ranges);
        owned_by_shard.push(ranges);
    }

    if total_owned == 0 {
        let initialized = initialize_slot_ownership_if_empty(&manifest.shards)?;
        if initialized {
            return Ok(());
        }
    }
    if total_owned != usize::from(SLOT_COUNT) {
        return Err(format!(
            "expected {SLOT_COUNT} owned slots across cluster before rebalance, found {total_owned}"
        ));
    }

    let targets = target_slot_counts(SLOT_COUNT, manifest.shards.len());
    loop {
        let donor_idx = owned_by_shard
            .iter()
            .zip(targets.iter())
            .enumerate()
            .filter_map(|(i, (ranges, &target))| {
                let have = total_slots_in_ranges(ranges);
                (have > target).then(|| (i, have - target))
            })
            .max_by_key(|&(_, surplus)| surplus)
            .map(|(i, _)| i);

        let receiver_idx = owned_by_shard
            .iter()
            .zip(targets.iter())
            .enumerate()
            .filter_map(|(i, (ranges, &target))| {
                let have = total_slots_in_ranges(ranges);
                (have < target).then(|| (i, target - have))
            })
            .max_by_key(|&(_, deficit)| deficit)
            .map(|(i, _)| i);

        let (Some(d_idx), Some(t_idx)) = (donor_idx, receiver_idx) else {
            break;
        };
        let surplus = total_slots_in_ranges(
            owned_by_shard
                .get(d_idx)
                .ok_or_else(|| "missing donor state".to_string())?,
        ) - targets.get(d_idx).copied().unwrap_or(0);
        let deficit = targets.get(t_idx).copied().unwrap_or(0)
            - total_slots_in_ranges(
                owned_by_shard
                    .get(t_idx)
                    .ok_or_else(|| "missing receiver state".to_string())?,
            );
        let move_slots = surplus.min(deficit);
        let Some((lo, hi)) = owned_by_shard
            .get_mut(d_idx)
            .and_then(|r| take_tail_subrange(r, move_slots))
        else {
            return Err("internal rebalance range split failure".to_string());
        };
        max_version += 1;
        let donor = manifest
            .shards
            .get(d_idx)
            .ok_or_else(|| "missing donor entry".to_string())?;
        let target = manifest
            .shards
            .get(t_idx)
            .ok_or_else(|| "missing target entry".to_string())?;
        execute_online_range_move(manifest, donor, target, lo, hi, max_version)?;
        if let Some(target_ranges) = owned_by_shard.get_mut(t_idx) {
            target_ranges.push((lo, hi));
            *target_ranges = normalize_ranges(std::mem::take(target_ranges));
        }
    }
    Ok(())
}

fn next_shard_id(shards: &[ShardEntry]) -> String {
    let used: HashSet<&str> = shards.iter().map(|s| s.shard_id.as_str()).collect();
    let mut n = shards.len() + 1;
    loop {
        let candidate = format!("shard-{n}");
        if !used.contains(candidate.as_str()) {
            return candidate;
        }
        n += 1;
    }
}

fn cmd_add(matches: &ArgMatches) -> Result<AdminRows, String> {
    let dir_raw = match_dir(matches)?;
    let (cluster_dir, mut manifest) = load_manifest(&dir_raw)?;
    for shard in &manifest.shards {
        if !is_shard_running(shard) {
            return Err(format!(
                "shard {} must be running before adding a new shard",
                shard.shard_id
            ));
        }
    }

    let shard_id = match matches.get_one::<String>("shard_id") {
        Some(explicit) => explicit.clone(),
        None => next_shard_id(&manifest.shards),
    };
    if manifest.shards.iter().any(|s| s.shard_id == shard_id) {
        return Err(format!("shard {shard_id:?} already exists in cluster"));
    }
    crate::shard::identity::validate_shard_id(&shard_id).map_err(|e| format!("invalid shard id {shard_id:?}: {e}"))?;

    let port_raw = matches.get_one::<String>("port").map(String::as_str).unwrap_or("0");
    let base_port: u16 = port_raw.parse().map_err(|_| format!("invalid --port {port_raw:?}"))?;
    let (sql_port, move_port) = if base_port == 0 {
        let p = allocate_ephemeral_ports(&manifest.listen_host, 2)?;
        let s = p.first().copied().ok_or_else(|| "missing SQL port".to_string())?;
        let m = p.get(1).copied().ok_or_else(|| "missing move port".to_string())?;
        (s, m)
    } else {
        let m = base_port
            .checked_add(1)
            .ok_or_else(|| "--port + 1 overflows u16".to_string())?;
        (base_port, m)
    };

    let mut max_ver = 0_u64;
    for shard in &manifest.shards {
        let rows = query_shard(shard, "SELECT shard_map_version FROM hdb_shard_identity")?;
        let v = rows
            .first("shard_map_version")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        if v > max_ver {
            max_ver = v;
        }
    }

    let new_entry = make_shard_entry(&cluster_dir, &shard_id, sql_port, move_port)?;
    manifest.shards.push(new_entry.clone());
    rewrite_all_node_configs(&manifest)?;
    save_manifest(&cluster_dir, &manifest)?;

    start_shard_daemon(&manifest, &new_entry)?;
    if max_ver > 0 {
        query_shard(&new_entry, &format!("ALTER SHARD MAP SET VERSION {max_ver} OWNED ()"))?;
    }

    if !matches.get_flag("no-rebalance") {
        rebalance_cluster(&manifest)?;
    }
    collect_status_rows(&manifest)
}

fn cmd_rebalance(matches: &ArgMatches) -> Result<AdminRows, String> {
    let dir_raw = match_dir(matches)?;
    let (_, manifest) = load_manifest(&dir_raw)?;
    rebalance_cluster(&manifest)?;
    collect_status_rows(&manifest)
}

fn cmd_remove(matches: &ArgMatches) -> Result<AdminRows, String> {
    if !matches.get_flag("yes") {
        return Err("refusing to remove a shard without --yes confirmation".to_string());
    }
    let target_id = matches
        .get_one::<String>("shard_id")
        .map(String::as_str)
        .ok_or_else(|| "missing SHARD_ID".to_string())?;

    let dir_raw = match_dir(matches)?;
    let (cluster_dir, mut manifest) = load_manifest(&dir_raw)?;
    if manifest.shards.len() < 2 {
        return Err("cannot remove the last remaining shard in a cluster".to_string());
    }
    let Some(donor_pos) = manifest.shards.iter().position(|s| s.shard_id == target_id) else {
        return Err(format!("shard {target_id:?} not found in cluster"));
    };
    for shard in &manifest.shards {
        if !is_shard_running(shard) {
            return Err(format!(
                "shard {} must be running while draining {target_id}",
                shard.shard_id
            ));
        }
    }

    let mut owned_by_shard = Vec::with_capacity(manifest.shards.len());
    let mut max_version = 0_u64;
    for shard in &manifest.shards {
        let (ver, ranges) = load_owned_ranges(shard)?;
        if ver > max_version {
            max_version = ver;
        }
        owned_by_shard.push(ranges);
    }

    let donor_ranges_initial = owned_by_shard.get(donor_pos).cloned().unwrap_or_default();
    let donor_slots = total_slots_in_ranges(&donor_ranges_initial);
    if donor_slots > 0 {
        let remaining_indices: Vec<usize> = (0..manifest.shards.len()).filter(|&i| i != donor_pos).collect();
        let target_counts = target_slot_counts(SLOT_COUNT, remaining_indices.len());
        let mut desired_by_idx: HashMap<usize, usize> = HashMap::new();
        for (slot_idx, &shard_idx) in remaining_indices.iter().enumerate() {
            let t = target_counts.get(slot_idx).copied().unwrap_or(0);
            desired_by_idx.insert(shard_idx, t);
        }

        let mut remaining_donor_ranges = donor_ranges_initial;
        while !remaining_donor_ranges.is_empty() {
            let receiver_idx = remaining_indices
                .iter()
                .copied()
                .map(|idx| {
                    let have = owned_by_shard.get(idx).map_or(0, |r| total_slots_in_ranges(r));
                    let want = desired_by_idx.get(&idx).copied().unwrap_or(have);
                    (idx, want.saturating_sub(have))
                })
                .max_by_key(|&(_, deficit)| deficit)
                .map(|(idx, _)| idx)
                .ok_or_else(|| "no remaining shard available to receive slots".to_string())?;

            let have = owned_by_shard.get(receiver_idx).map_or(0, |r| total_slots_in_ranges(r));
            let want = desired_by_idx.get(&receiver_idx).copied().unwrap_or(have);
            let chunk_budget = want
                .saturating_sub(have)
                .max(1)
                .min(total_slots_in_ranges(&remaining_donor_ranges));

            let Some((lo, hi)) = take_tail_subrange(&mut remaining_donor_ranges, chunk_budget) else {
                break;
            };
            max_version += 1;
            let donor = manifest
                .shards
                .get(donor_pos)
                .ok_or_else(|| "missing donor entry".to_string())?;
            let target = manifest
                .shards
                .get(receiver_idx)
                .ok_or_else(|| "missing target entry".to_string())?;
            execute_online_range_move(&manifest, donor, target, lo, hi, max_version)?;
            if let Some(target_ranges) = owned_by_shard.get_mut(receiver_idx) {
                target_ranges.push((lo, hi));
                *target_ranges = normalize_ranges(std::mem::take(target_ranges));
            }
        }
    }

    let removed = manifest.shards.remove(donor_pos);
    stop_shard_daemon(&removed, false)?;
    rewrite_all_node_configs(&manifest)?;
    save_manifest(&cluster_dir, &manifest)?;

    collect_status_rows(&manifest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::commands;

    #[test]
    fn cluster_subcommands_do_not_collide_with_admin_table() {
        let subs = cluster_subcommands();
        for sub in &subs {
            assert!(
                commands::find("shard", sub.get_name()).is_none(),
                "cluster verb '{}' shadows an admin table shard command",
                sub.get_name()
            );
        }
    }

    #[test]
    fn even_slot_ranges_cover_all_16384_slots_disjointly() {
        for n in 1..=8 {
            let ranges = even_slot_ranges(SLOT_COUNT, n);
            assert_eq!(ranges.len(), n);
            let mut expected_start = 0_u16;
            let mut sum = 0_usize;
            for (lo, hi) in ranges {
                assert_eq!(lo, expected_start);
                assert!(lo <= hi);
                sum += usize::from(hi - lo) + 1;
                expected_start = hi.saturating_add(1);
            }
            assert_eq!(sum, usize::from(SLOT_COUNT));
        }
    }

    #[test]
    fn info_schema_type_mapping_handles_widths_and_aliases() {
        assert_eq!(sql_type_from_info_schema("Int8", "int8"), "BIGINT");
        assert_eq!(sql_type_from_info_schema("Varchar(Some(64))", "varchar"), "VARCHAR(64)");
        assert_eq!(sql_type_from_info_schema("Char(Some(4))", "bpchar"), "CHAR(4)");
        assert_eq!(sql_type_from_info_schema("Array(Int4)", "_int4"), "INTEGER[]");
    }

    #[test]
    fn table_name_splitter_and_quoting() {
        assert_eq!(
            split_table_name("orders").unwrap_or_default(),
            ("public".to_string(), "orders".to_string())
        );
        assert_eq!(
            split_table_name("\"app\".\"order_items\"").unwrap_or_default(),
            ("app".to_string(), "order_items".to_string())
        );
        assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
        assert_eq!(escape_literal("o'hare"), "o''hare");
    }
}
