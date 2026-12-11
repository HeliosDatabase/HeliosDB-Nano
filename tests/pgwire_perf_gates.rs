#![allow(clippy::cast_precision_loss, clippy::too_many_lines)]

//! Track 8D: Locked PG-wire performance gates (`pgbench`, `pg35`, `1m_row`).
//!
//! Run via `scripts/perf_gate.sh` or directly:
//! ```text
//! HELIOS_PERF_SUITE=all HELIOS_PERF_TIER=ci cargo test --release --test pgwire_perf_gates -- --ignored --nocapture
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures::{pin_mut, SinkExt};
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::{Config, EmbeddedDatabase};
use serde::Serialize;
use tokio::sync::Barrier;
use tokio::task::JoinHandle;
use tokio_postgres::types::{FromSql, ToSql, Type};
use tokio_postgres::{Client, NoTls, Row, SimpleQueryMessage, Statement};

type GateResult<T> = Result<T, String>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum PerfSuite {
    All,
    Pgbench,
    Pg35,
    OneMRow,
}

impl PerfSuite {
    fn from_env() -> GateResult<Self> {
        let raw = std::env::var("HELIOS_PERF_SUITE").unwrap_or_else(|_| "all".to_string());
        match raw.trim().to_ascii_lowercase().as_str() {
            "all" => Ok(Self::All),
            "pgbench" => Ok(Self::Pgbench),
            "pg35" => Ok(Self::Pg35),
            "1m_row" | "1m-row" | "1mrow" => Ok(Self::OneMRow),
            other => Err(format!(
                "invalid HELIOS_PERF_SUITE={other:?}; expected pgbench|pg35|1m_row|all"
            )),
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Pgbench => "pgbench",
            Self::Pg35 => "pg35",
            Self::OneMRow => "1m_row",
        }
    }

    const fn includes_pgbench(self) -> bool {
        matches!(self, Self::All | Self::Pgbench)
    }

    const fn includes_pg35(self) -> bool {
        matches!(self, Self::All | Self::Pg35)
    }

    const fn includes_1m_row(self) -> bool {
        matches!(self, Self::All | Self::OneMRow)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PerfTier {
    Ci,
    Release,
}

impl PerfTier {
    fn from_env() -> GateResult<Self> {
        let raw = std::env::var("HELIOS_PERF_TIER").unwrap_or_else(|_| "ci".to_string());
        match raw.trim().to_ascii_lowercase().as_str() {
            "ci" => Ok(Self::Ci),
            "release" => Ok(Self::Release),
            other => Err(format!("invalid HELIOS_PERF_TIER={other:?}; expected ci|release")),
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Ci => "ci",
            Self::Release => "release",
        }
    }

    const fn pgbench_rows(self) -> usize {
        match self {
            Self::Ci => 20_000,
            Self::Release => 100_000,
        }
    }

    const fn pgbench_branches(self) -> usize {
        match self {
            Self::Ci => 4,
            Self::Release => 10,
        }
    }

    const fn pgbench_tellers(self) -> usize {
        match self {
            Self::Ci => 40,
            Self::Release => 100,
        }
    }

    const fn concurrency(self) -> usize {
        match self {
            Self::Ci => 16,
            Self::Release => 32,
        }
    }

    const fn window(self) -> BenchWindow {
        match self {
            Self::Ci => BenchWindow {
                warmup: Duration::from_millis(200),
                duration: Duration::from_millis(1500),
            },
            Self::Release => BenchWindow {
                warmup: Duration::from_millis(500),
                duration: Duration::from_secs(5),
            },
        }
    }

    const fn pg35_iters(self) -> usize {
        match self {
            Self::Ci => 30,
            Self::Release => 200,
        }
    }

    const fn one_m_rows(self) -> usize {
        match self {
            Self::Ci => 100_000,
            Self::Release => 1_000_000,
        }
    }
}

#[derive(Clone, Copy)]
struct BenchWindow {
    warmup: Duration,
    duration: Duration,
}

#[derive(Serialize)]
struct GateReceipt {
    schema_version: u32,
    protocol: &'static str,
    suite: &'static str,
    tier: &'static str,
    timestamp_epoch_secs: u64,
    host: HostInfo,
    server_config: ServerInfo,
    pg_ref_enabled: bool,
    metrics: BTreeMap<String, MetricRecord>,
    suites: BTreeMap<String, BTreeMap<String, MetricRecord>>,
}

#[derive(Serialize)]
struct HostInfo {
    logical_cpus: usize,
}

#[derive(Serialize)]
struct ServerInfo {
    max_connections: usize,
    memory_only: bool,
    durable_commit: bool,
    statement_offload: bool,
}

#[derive(Clone, Serialize)]
struct MetricRecord {
    suite: String,
    name: String,
    value: f64,
    unit: String,
    higher_is_better: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    category: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    clients: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    iterations: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ops: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    elapsed_secs: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    p50_us: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    p95_us: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pg_value: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    speedup: Option<f64>,
}

struct GateServer {
    accept_handle: Option<JoinHandle<()>>,
    srv_rt: Option<tokio::runtime::Runtime>,
    db: Option<Arc<EmbeddedDatabase>>,
    port: u16,
    db_dir: PathBuf,
    memory_only: bool,
}

impl GateServer {
    fn start(memory_only: bool) -> GateResult<Self> {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
        let dir_name = format!(".tmp_pgwire_gate_{}_{}", std::process::id(), nanos);
        let hdb_root = Path::new("/home/admin/HDB");
        let db_dir = if hdb_root.is_dir() {
            hdb_root.join(&dir_name)
        } else {
            std::env::temp_dir().join(&dir_name)
        };
        std::fs::create_dir_all(&db_dir).map_err(|e| format!("create gate db dir {}: {e}", db_dir.display()))?;

        let mut cfg = Config::default();
        cfg.storage.path = Some(db_dir.clone());
        cfg.storage.memory_only = memory_only;
        cfg.storage.durable_commit = false;
        cfg.performance.result_cache_max_bytes = 16 * 1024 * 1024;
        cfg.server.max_connections = 128;

        let db =
            Arc::new(EmbeddedDatabase::with_config(cfg).map_err(|e| format!("EmbeddedDatabase::with_config: {e}"))?);

        heliosdb_nano::runtime_offload::enable_for_server();
        let workers = std::thread::available_parallelism().map_or(8, |n| n.get().clamp(4, 16));
        let srv_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name("pgwire-gate-srv")
            .enable_all()
            .build()
            .map_err(|e| format!("build server runtime: {e}"))?;

        let db_for_srv = Arc::clone(&db);
        let (port, accept_handle) = srv_rt.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| format!("bind 127.0.0.1:0: {e}"))?;
            let addr = listener.local_addr().map_err(|e| format!("listener local_addr: {e}"))?;
            let server = PgServer::new(PgServerConfig::with_address(addr).with_max_connections(128), db_for_srv)
                .map_err(|e| format!("PgServer::new: {e}"))?;
            let handle = tokio::spawn(async move {
                let _ = server.serve_with_listener(listener).await;
            });
            Ok::<(u16, JoinHandle<()>), String>((addr.port(), handle))
        })?;

        Ok(Self {
            accept_handle: Some(accept_handle),
            srv_rt: Some(srv_rt),
            db: Some(db),
            port,
            db_dir,
            memory_only,
        })
    }

    fn connstr(&self) -> String {
        format!(
            "host=127.0.0.1 port={} user=postgres dbname=postgres connect_timeout=10",
            self.port
        )
    }
}

impl Drop for GateServer {
    fn drop(&mut self) {
        if let Some(handle) = self.accept_handle.take() {
            handle.abort();
        }
        if let Some(rt) = self.srv_rt.take() {
            rt.shutdown_timeout(Duration::from_secs(2));
        }
        drop(self.db.take());
        let _ = std::fs::remove_dir_all(&self.db_dir);
    }
}

/// RAII cleanup guard for PostgreSQL 18.4 reference objects (`w8_pg_ref_*` and `pg35_ref_*`).
struct PgRefGuard {
    connstr: String,
}

impl PgRefGuard {
    const fn new(connstr: String) -> Self {
        Self { connstr }
    }

    fn cleanup_now(&self) {
        let Ok(rt) = tokio::runtime::Builder::new_current_thread().enable_all().build() else {
            return;
        };
        let connstr = self.connstr.clone();
        rt.block_on(async move {
            let Ok((client, connection)) = tokio_postgres::connect(&connstr, NoTls).await else {
                return;
            };
            tokio::spawn(async move {
                let _ = connection.await;
            });
            Self::drop_prefixed_objects(&client, "pg_matviews", "matviewname", "MATERIALIZED VIEW").await;
            Self::drop_prefixed_objects(&client, "pg_views", "viewname", "VIEW").await;
            Self::drop_prefixed_objects(&client, "pg_tables", "tablename", "TABLE").await;
            let _ = client
                .batch_execute("DROP FUNCTION IF EXISTS w8_pg_ref_w8_loop_10k(INT)")
                .await;
        });
    }

    async fn drop_prefixed_objects(client: &Client, catalog: &str, col: &str, kind: &str) {
        let query = format!(
            "SELECT {col}::text FROM {catalog} \
             WHERE schemaname = 'public' \
               AND ({col} LIKE 'w8_pg_ref_%' OR {col} LIKE 'pg35_ref_%')"
        );
        if let Ok(rows) = client.query(&query, &[]).await {
            for row in rows {
                if let Ok(name) = row.try_get::<_, String>(0) {
                    let _ = client
                        .batch_execute(&format!("DROP {kind} IF EXISTS {name} CASCADE"))
                        .await;
                }
            }
        }
    }
}

impl Drop for PgRefGuard {
    fn drop(&mut self) {
        self.cleanup_now();
    }
}

#[derive(Clone, Debug)]
enum ScalarVal {
    Null,
    Int(i64),
    Decimal(f64),
}

fn parse_pg_numeric(raw: &[u8]) -> Result<f64, Box<dyn StdError + Send + Sync>> {
    if raw.len() < 8 {
        return Err("short PostgreSQL NUMERIC header".into());
    }
    let read_i16 = |idx: usize| -> Result<i16, Box<dyn StdError + Send + Sync>> {
        let hi = *raw.get(idx).ok_or("numeric header oob")?;
        let lo = *raw.get(idx + 1).ok_or("numeric header oob")?;
        Ok(i16::from_be_bytes([hi, lo]))
    };
    let read_u16 = |idx: usize| -> Result<u16, Box<dyn StdError + Send + Sync>> {
        let hi = *raw.get(idx).ok_or("numeric header oob")?;
        let lo = *raw.get(idx + 1).ok_or("numeric header oob")?;
        Ok(u16::from_be_bytes([hi, lo]))
    };
    let count = usize::try_from(read_i16(0)?)?;
    let weight = i32::from(read_i16(2)?);
    let sign = read_u16(4)?;
    let scale = read_u16(6)?;
    if raw.len() != 8 + count * 2 || !matches!(sign, 0 | 0x4000) || scale > 16383 {
        return Err("malformed PostgreSQL NUMERIC".into());
    }
    let mut value = 0.0_f64;
    for i in 0..count {
        let digit = read_u16(8 + i * 2)?;
        if digit >= 10_000 {
            return Err("invalid NUMERIC digit".into());
        }
        value += f64::from(digit) * 10_000.0_f64.powi(weight - i32::try_from(i)?);
    }
    let signed_val = if sign == 0x4000 { -value } else { value };
    if signed_val.is_finite() {
        Ok(signed_val)
    } else {
        Err("non-finite NUMERIC".into())
    }
}

impl<'a> FromSql<'a> for ScalarVal {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn StdError + Send + Sync>> {
        match *ty {
            Type::INT2 => Ok(Self::Int(i64::from(i16::from_sql(ty, raw)?))),
            Type::INT4 => Ok(Self::Int(i64::from(i32::from_sql(ty, raw)?))),
            Type::INT8 => Ok(Self::Int(i64::from_sql(ty, raw)?)),
            Type::FLOAT4 => Ok(Self::Decimal(f64::from(f32::from_sql(ty, raw)?))),
            Type::FLOAT8 => Ok(Self::Decimal(f64::from_sql(ty, raw)?)),
            Type::NUMERIC => Ok(Self::Decimal(parse_pg_numeric(raw)?)),
            _ => Err(format!("unsupported PG result type {ty}").into()),
        }
    }

    fn from_sql_null(_: &Type) -> Result<Self, Box<dyn StdError + Send + Sync>> {
        Ok(Self::Null)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(
            *ty,
            Type::INT2 | Type::INT4 | Type::INT8 | Type::FLOAT4 | Type::FLOAT8 | Type::NUMERIC
        )
    }
}

fn fmt_pg_err(err: &tokio_postgres::Error) -> String {
    if let Some(db) = err.as_db_error() {
        match db.detail() {
            Some(detail) if !detail.is_empty() => {
                format!("{} {}: {} ({detail})", db.code().code(), db.severity(), db.message())
            }
            _ => format!("{} {}: {}", db.code().code(), db.severity(), db.message()),
        }
    } else {
        err.to_string()
    }
}

enum ParamVal {
    Int4(i32),
    Int8(i64),
    Text(String),
}

impl ParamVal {
    fn as_sql(&self) -> &(dyn ToSql + Sync) {
        match self {
            Self::Int4(v) => v,
            Self::Int8(v) => v,
            Self::Text(v) => v,
        }
    }
}

async fn connect_pg(connstr: &str) -> GateResult<Client> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match tokio_postgres::connect(connstr, NoTls).await {
            Ok((client, connection)) => {
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                return Ok(client);
            }
            Err(err) if Instant::now() >= deadline => {
                return Err(format!("connect({connstr}) timed out: {err}"));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    }
}

async fn query_i64_sum(client: &Client, sql: &str) -> GateResult<i64> {
    let row = client
        .query_one(sql, &[])
        .await
        .map_err(|e| format!("query_i64_sum({sql}): {e}"))?;
    let val: ScalarVal = row.try_get(0).map_err(|e| format!("decode scalar ({sql}): {e}"))?;
    match val {
        ScalarVal::Null => Ok(0),
        ScalarVal::Int(n) => Ok(n),
        ScalarVal::Decimal(f) => format!("{:.0}", f.round())
            .parse::<i64>()
            .map_err(|e| format!("parse numeric sum ({sql}): {e}")),
    }
}

fn percentile_us(sorted_us: &[f64], num: usize, den: usize) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let rank = (sorted_us.len() * num).div_ceil(den).max(1);
    let idx = rank.min(sorted_us.len()) - 1;
    sorted_us.get(idx).copied().unwrap_or(0.0)
}

fn median_us(samples: &[f64]) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mid = sorted.len() / 2;
    if sorted.len() % 2 == 1 {
        sorted.get(mid).copied().unwrap_or(0.0)
    } else {
        let a = sorted.get(mid.saturating_sub(1)).copied().unwrap_or(0.0);
        let b = sorted.get(mid).copied().unwrap_or(0.0);
        (a + b) * 0.5
    }
}

#[derive(Clone, Copy)]
struct ThroughputStats {
    ops: u64,
    elapsed_secs: f64,
    rate: f64,
    p50_us: f64,
    p95_us: f64,
}

async fn run_timed_workers<F, Fut>(clients: usize, win: BenchWindow, worker_fn: F) -> GateResult<ThroughputStats>
where
    F: Fn(usize, Arc<Barrier>, Arc<AtomicBool>, Arc<AtomicBool>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = GateResult<Vec<f64>>> + Send + 'static,
{
    let barrier = Arc::new(Barrier::new(clients + 1));
    let measure = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::with_capacity(clients);
    for wid in 0..clients {
        let fut = worker_fn(wid, Arc::clone(&barrier), Arc::clone(&measure), Arc::clone(&stop));
        handles.push(tokio::spawn(fut));
    }

    barrier.wait().await;
    tokio::time::sleep(win.warmup).await;
    measure.store(true, Ordering::Release);
    let t0 = Instant::now();
    tokio::time::sleep(win.duration).await;
    stop.store(true, Ordering::Release);
    let elapsed_secs = t0.elapsed().as_secs_f64().max(1e-6);

    let mut all_latencies = Vec::new();
    for h in handles {
        let mut lats = h.await.map_err(|e| format!("worker join error: {e}"))??;
        all_latencies.append(&mut lats);
    }
    all_latencies.sort_by(f64::total_cmp);
    let ops = all_latencies.len() as u64;
    let rate = (ops as f64) / elapsed_secs;
    Ok(ThroughputStats {
        ops,
        elapsed_secs,
        rate,
        p50_us: percentile_us(&all_latencies, 50, 100),
        p95_us: percentile_us(&all_latencies, 95, 100),
    })
}

struct MetricSpec<'a> {
    suite: &'a str,
    name: &'a str,
    unit: &'a str,
    clients: Option<usize>,
    rows: Option<usize>,
}

fn record_throughput(
    metrics: &mut BTreeMap<String, MetricRecord>,
    suites: &mut BTreeMap<String, BTreeMap<String, MetricRecord>>,
    spec: &MetricSpec<'_>,
    nano: ThroughputStats,
    pg: Option<ThroughputStats>,
) {
    let pg_value = pg.map(|p| p.rate);
    let speedup = pg_value.and_then(|pv| if pv > 0.0 { Some(nano.rate / pv) } else { None });
    let rec = MetricRecord {
        suite: spec.suite.to_string(),
        name: spec.name.to_string(),
        value: nano.rate,
        unit: spec.unit.to_string(),
        higher_is_better: true,
        category: None,
        clients: spec.clients,
        rows: spec.rows,
        iterations: None,
        ops: Some(nano.ops),
        elapsed_secs: Some(nano.elapsed_secs),
        p50_us: Some(nano.p50_us),
        p95_us: Some(nano.p95_us),
        pg_value,
        speedup,
    };
    metrics.insert(format!("{}.{}", spec.suite, spec.name), rec.clone());
    suites
        .entry(spec.suite.to_string())
        .or_default()
        .insert(spec.name.to_string(), rec);
}

// ============================================================================
// Suite (a): pgbench (6 canonical cells)
// ============================================================================

async fn setup_pgbench_tables(
    client: &Client,
    p: &str,
    rows: usize,
    branches: usize,
    tellers: usize,
) -> GateResult<()> {
    let ddl = format!(
        "DROP TABLE IF EXISTS {p}history CASCADE;
         DROP TABLE IF EXISTS {p}accounts CASCADE;
         DROP TABLE IF EXISTS {p}tellers CASCADE;
         DROP TABLE IF EXISTS {p}branches CASCADE;
         CREATE TABLE {p}branches (bid INT PRIMARY KEY, bbalance BIGINT NOT NULL, filler CHAR(88));
         CREATE TABLE {p}tellers (tid INT PRIMARY KEY, bid INT NOT NULL, tbalance BIGINT NOT NULL, filler CHAR(84));
         CREATE TABLE {p}accounts (aid INT PRIMARY KEY, bid INT NOT NULL, abalance BIGINT NOT NULL, filler CHAR(84));
         CREATE TABLE {p}history (tid INT, bid INT, aid INT, delta BIGINT, mtime TIMESTAMP);"
    );
    client
        .batch_execute(&ddl)
        .await
        .map_err(|e| format!("setup pgbench DDL ({p}): {e}"))?;

    let mut branch_sql = format!("INSERT INTO {p}branches VALUES ");
    for bid in 1..=branches {
        if bid > 1 {
            branch_sql.push(',');
        }
        let _ = write!(branch_sql, "({bid}, 0, 'b')");
    }
    client
        .batch_execute(&branch_sql)
        .await
        .map_err(|e| format!("insert branches: {e}"))?;

    let mut teller_sql = format!("INSERT INTO {p}tellers VALUES ");
    for tid in 1..=tellers {
        if tid > 1 {
            teller_sql.push(',');
        }
        let bid = ((tid - 1) % branches) + 1;
        let _ = write!(teller_sql, "({tid}, {bid}, 0, 't')");
    }
    client
        .batch_execute(&teller_sql)
        .await
        .map_err(|e| format!("insert tellers: {e}"))?;

    let copy_sql = format!("COPY {p}accounts FROM STDIN");
    let sink = client
        .copy_in(&copy_sql)
        .await
        .map_err(|e| format!("copy_in start ({p}accounts): {e}"))?;
    pin_mut!(sink);
    let mut chunk = String::with_capacity(256 * 1024);
    for aid in 1..=rows {
        let bid = ((aid - 1) % branches) + 1;
        let _ = writeln!(chunk, "{aid}\t{bid}\t1000\ta");
        if aid % 8_192 == 0 || aid == rows {
            sink.as_mut()
                .send(Bytes::from(std::mem::take(&mut chunk)))
                .await
                .map_err(|e| format!("copy_in send ({p}accounts): {e}"))?;
        }
    }
    let copied = sink
        .finish()
        .await
        .map_err(|e| format!("copy_in finish ({p}accounts): {e}"))?;
    if usize::try_from(copied).ok() != Some(rows) {
        return Err(format!("expected {rows} copied rows into {p}accounts, got {copied}"));
    }
    Ok(())
}

async fn bench_pk_select(
    connstr: &str,
    table: &str,
    clients: usize,
    rows: usize,
    win: BenchWindow,
) -> GateResult<ThroughputStats> {
    let conn = connstr.to_string();
    let tbl = table.to_string();
    run_timed_workers(clients, win, move |wid, barrier, measure, stop| {
        let conn = conn.clone();
        let tbl = tbl.clone();
        async move {
            let client = connect_pg(&conn).await?;
            let stmt = client
                .prepare_typed(&format!("SELECT abalance FROM {tbl} WHERE aid = $1"), &[Type::INT4])
                .await
                .map_err(|e| format!("prepare pk select: {e}"))?;
            barrier.wait().await;
            let mut lats = Vec::with_capacity(16_384);
            let mut step = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let aid =
                    i32::try_from(((wid * 997 + step * 31) % rows) + 1).map_err(|e| format!("aid fit i32: {e}"))?;
                step += 1;
                let t0 = Instant::now();
                let row = client
                    .query_one(&stmt, &[&aid])
                    .await
                    .map_err(|e| format!("pk select query_one: {e}"))?;
                let _: i64 = row.try_get(0).map_err(|e| format!("pk select decode: {e}"))?;
                if measure.load(Ordering::Relaxed) {
                    lats.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
                }
            }
            Ok(lats)
        }
    })
    .await
}

async fn bench_raw_2stmt_rc_c1(
    connstr: &str,
    table: &str,
    rows: usize,
    win: BenchWindow,
) -> GateResult<ThroughputStats> {
    let admin = connect_pg(connstr).await?;
    let before_sum = query_i64_sum(&admin, &format!("SELECT SUM(abalance) FROM {table}")).await?;

    let conn = connstr.to_string();
    let tbl = table.to_string();
    let net_delta = Arc::new(AtomicI64::new(0));
    let net_delta_w = Arc::clone(&net_delta);

    let stats = run_timed_workers(1, win, move |_wid, barrier, measure, stop| {
        let conn = conn.clone();
        let tbl = tbl.clone();
        let net_delta_w = Arc::clone(&net_delta_w);
        async move {
            let client = connect_pg(&conn).await?;
            client
                .batch_execute("SET synchronous_commit = off")
                .await
                .map_err(|e| format!("set sync_commit off: {e}"))?;
            let s_upd = client
                .prepare_typed(
                    &format!("UPDATE {tbl} SET abalance = abalance + $1 WHERE aid = $2"),
                    &[Type::INT8, Type::INT4],
                )
                .await
                .map_err(|e| format!("prepare raw update: {e}"))?;
            let s_sel = client
                .prepare_typed(&format!("SELECT abalance FROM {tbl} WHERE aid = $1"), &[Type::INT4])
                .await
                .map_err(|e| format!("prepare raw select: {e}"))?;
            barrier.wait().await;
            let mut lats = Vec::with_capacity(8_192);
            let mut step = 0usize;
            let mut local_delta = 0_i64;
            while !stop.load(Ordering::Relaxed) {
                let aid = i32::try_from(((step * 37) % rows) + 1).map_err(|e| format!("aid fit i32: {e}"))?;
                let delta: i64 = if step % 2 == 0 { 7 } else { -3 };
                step += 1;
                let t0 = Instant::now();
                client
                    .batch_execute("BEGIN")
                    .await
                    .map_err(|e| format!("raw BEGIN: {e}"))?;
                let n = client
                    .execute(&s_upd, &[&delta, &aid])
                    .await
                    .map_err(|e| format!("raw UPDATE: {e}"))?;
                if n != 1 {
                    return Err(format!("raw UPDATE affected {n} rows, expected 1"));
                }
                let row = client
                    .query_one(&s_sel, &[&aid])
                    .await
                    .map_err(|e| format!("raw SELECT: {e}"))?;
                let _: i64 = row.try_get(0).map_err(|e| format!("raw SELECT decode: {e}"))?;
                client
                    .batch_execute("COMMIT")
                    .await
                    .map_err(|e| format!("raw COMMIT: {e}"))?;
                local_delta += delta;
                if measure.load(Ordering::Relaxed) {
                    lats.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
                }
            }
            net_delta_w.fetch_add(local_delta, Ordering::Relaxed);
            Ok(lats)
        }
    })
    .await?;

    let after_sum = query_i64_sum(&admin, &format!("SELECT SUM(abalance) FROM {table}")).await?;
    let expected = before_sum + net_delta.load(Ordering::Relaxed);
    if after_sum != expected {
        return Err(format!(
            "raw_2stmt balance conservation violated on {table}: got {after_sum}, expected {expected}"
        ));
    }
    Ok(stats)
}

struct TpcbStmts {
    ua: Statement,
    sa: Statement,
    ut: Statement,
    ub: Statement,
    ih: Statement,
}

async fn prepare_tpcb_stmts(client: &Client, p: &str) -> GateResult<TpcbStmts> {
    let ua = client
        .prepare_typed(
            &format!("UPDATE {p}accounts SET abalance = abalance + $1 WHERE aid = $2"),
            &[Type::INT8, Type::INT4],
        )
        .await
        .map_err(|e| format!("prepare tpcb ua: {e}"))?;
    let sa = client
        .prepare_typed(
            &format!("SELECT abalance FROM {p}accounts WHERE aid = $1"),
            &[Type::INT4],
        )
        .await
        .map_err(|e| format!("prepare tpcb sa: {e}"))?;
    let ut = client
        .prepare_typed(
            &format!("UPDATE {p}tellers SET tbalance = tbalance + $1 WHERE tid = $2"),
            &[Type::INT8, Type::INT4],
        )
        .await
        .map_err(|e| format!("prepare tpcb ut: {e}"))?;
    let ub = client
        .prepare_typed(
            &format!("UPDATE {p}branches SET bbalance = bbalance + $1 WHERE bid = $2"),
            &[Type::INT8, Type::INT4],
        )
        .await
        .map_err(|e| format!("prepare tpcb ub: {e}"))?;
    let ih = client
        .prepare_typed(
            &format!(
                "INSERT INTO {p}history (tid, bid, aid, delta, mtime) \
                 VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)"
            ),
            &[Type::INT4, Type::INT4, Type::INT4, Type::INT8],
        )
        .await
        .map_err(|e| format!("prepare tpcb ih: {e}"))?;
    Ok(TpcbStmts { ua, sa, ut, ub, ih })
}

#[derive(Clone, Copy)]
struct TpcbParams {
    clients: usize,
    rows: usize,
    tellers: usize,
    branches: usize,
    sync_on: bool,
}

async fn bench_tpcb_5stmt(
    connstr: &str,
    prefix: &str,
    params: TpcbParams,
    win: BenchWindow,
) -> GateResult<ThroughputStats> {
    let admin = connect_pg(connstr).await?;
    let before_a = query_i64_sum(&admin, &format!("SELECT SUM(abalance) FROM {prefix}accounts")).await?;
    let before_t = query_i64_sum(&admin, &format!("SELECT SUM(tbalance) FROM {prefix}tellers")).await?;
    let before_b = query_i64_sum(&admin, &format!("SELECT SUM(bbalance) FROM {prefix}branches")).await?;

    let conn = connstr.to_string();
    let p = prefix.to_string();
    let net_delta = Arc::new(AtomicI64::new(0));
    let net_delta_w = Arc::clone(&net_delta);
    let sync_sql = if params.sync_on {
        "SET synchronous_commit = on"
    } else {
        "SET synchronous_commit = off"
    };

    let stats = run_timed_workers(params.clients, win, move |wid, barrier, measure, stop| {
        let conn = conn.clone();
        let p = p.clone();
        let net_delta_w = Arc::clone(&net_delta_w);
        async move {
            let client = connect_pg(&conn).await?;
            client
                .batch_execute(sync_sql)
                .await
                .map_err(|e| format!("tpcb set synchronous_commit: {e}"))?;
            let st = prepare_tpcb_stmts(&client, &p).await?;
            barrier.wait().await;
            let mut lats = Vec::with_capacity(8_192);
            let mut step = 0usize;
            let mut local_delta = 0_i64;
            while !stop.load(Ordering::Relaxed) {
                let aid = i32::try_from(((wid * 1993 + step * 73) % params.rows) + 1)
                    .map_err(|e| format!("aid fit i32: {e}"))?;
                let tid_usize = ((wid + step) % params.tellers) + 1;
                let tid = i32::try_from(tid_usize).map_err(|e| format!("tid fit i32: {e}"))?;
                let bid =
                    i32::try_from(((tid_usize - 1) % params.branches) + 1).map_err(|e| format!("bid fit i32: {e}"))?;
                let delta: i64 = if step % 2 == 0 { 11 } else { -3 };
                step += 1;

                let t0 = Instant::now();
                client
                    .batch_execute("BEGIN")
                    .await
                    .map_err(|e| format!("tpcb BEGIN: {e}"))?;
                client
                    .execute(&st.ua, &[&delta, &aid])
                    .await
                    .map_err(|e| format!("tpcb ua: {e}"))?;
                let row = client
                    .query_one(&st.sa, &[&aid])
                    .await
                    .map_err(|e| format!("tpcb sa: {e}"))?;
                let _: i64 = row.try_get(0).map_err(|e| format!("tpcb sa decode: {e}"))?;
                client
                    .execute(&st.ut, &[&delta, &tid])
                    .await
                    .map_err(|e| format!("tpcb ut: {e}"))?;
                client
                    .execute(&st.ub, &[&delta, &bid])
                    .await
                    .map_err(|e| format!("tpcb ub: {e}"))?;
                client
                    .execute(&st.ih, &[&tid, &bid, &aid, &delta])
                    .await
                    .map_err(|e| format!("tpcb ih: {e}"))?;
                client
                    .batch_execute("COMMIT")
                    .await
                    .map_err(|e| format!("tpcb COMMIT: {e}"))?;
                local_delta += delta;
                if measure.load(Ordering::Relaxed) {
                    lats.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
                }
            }
            net_delta_w.fetch_add(local_delta, Ordering::Relaxed);
            Ok(lats)
        }
    })
    .await?;

    let delta = net_delta.load(Ordering::Relaxed);
    let after_a = query_i64_sum(&admin, &format!("SELECT SUM(abalance) FROM {prefix}accounts")).await?;
    let after_t = query_i64_sum(&admin, &format!("SELECT SUM(tbalance) FROM {prefix}tellers")).await?;
    let after_b = query_i64_sum(&admin, &format!("SELECT SUM(bbalance) FROM {prefix}branches")).await?;
    if after_a != before_a + delta || after_t != before_t + delta || after_b != before_b + delta {
        return Err(format!(
            "tpcb balance conservation failed ({prefix}): delta={delta}, a={before_a}->{after_a}, t={before_t}->{after_t}, b={before_b}->{after_b}"
        ));
    }
    Ok(stats)
}

async fn bench_m12_mixed_80_20(
    connstr: &str,
    table: &str,
    clients: usize,
    rows: usize,
    win: BenchWindow,
) -> GateResult<ThroughputStats> {
    let admin = connect_pg(connstr).await?;
    let before_sum = query_i64_sum(&admin, &format!("SELECT SUM(abalance) FROM {table}")).await?;

    let conn = connstr.to_string();
    let tbl = table.to_string();
    let total_updates = Arc::new(AtomicI64::new(0));
    let total_updates_w = Arc::clone(&total_updates);

    let stats = run_timed_workers(clients, win, move |wid, barrier, measure, stop| {
        let conn = conn.clone();
        let tbl = tbl.clone();
        let total_updates_w = Arc::clone(&total_updates_w);
        async move {
            let client = connect_pg(&conn).await?;
            client
                .batch_execute("SET synchronous_commit = off")
                .await
                .map_err(|e| format!("m12 sync off: {e}"))?;
            let s_sel = client
                .prepare_typed(&format!("SELECT abalance FROM {tbl} WHERE aid = $1"), &[Type::INT4])
                .await
                .map_err(|e| format!("prepare m12 sel: {e}"))?;
            let s_upd = client
                .prepare_typed(
                    &format!("UPDATE {tbl} SET abalance = abalance + 1 WHERE aid = $1"),
                    &[Type::INT4],
                )
                .await
                .map_err(|e| format!("prepare m12 upd: {e}"))?;

            barrier.wait().await;
            let mut lats = Vec::with_capacity(16_384);
            let mut step = 0usize;
            let mut local_updates = 0_i64;
            while !stop.load(Ordering::Relaxed) {
                let aid =
                    i32::try_from(((wid * 997 + step * 31) % rows) + 1).map_err(|e| format!("aid fit i32: {e}"))?;
                let is_write = step % 5 == 0;
                step += 1;
                let t0 = Instant::now();
                if is_write {
                    let n = client
                        .execute(&s_upd, &[&aid])
                        .await
                        .map_err(|e| format!("m12 update: {e}"))?;
                    if n != 1 {
                        return Err(format!("m12 update affected {n} rows"));
                    }
                    local_updates += 1;
                } else {
                    let row = client
                        .query_one(&s_sel, &[&aid])
                        .await
                        .map_err(|e| format!("m12 select: {e}"))?;
                    let _: i64 = row.try_get(0).map_err(|e| format!("m12 select decode: {e}"))?;
                }
                if measure.load(Ordering::Relaxed) {
                    lats.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
                }
            }
            total_updates_w.fetch_add(local_updates, Ordering::Relaxed);
            Ok(lats)
        }
    })
    .await?;

    let after_sum = query_i64_sum(&admin, &format!("SELECT SUM(abalance) FROM {table}")).await?;
    let expected = before_sum + total_updates.load(Ordering::Relaxed);
    if after_sum != expected {
        return Err(format!(
            "m12 balance conservation failed on {table}: got {after_sum}, expected {expected}"
        ));
    }
    Ok(stats)
}

async fn run_pgbench_suite_for_target(
    connstr: &str,
    prefix: &str,
    tier: PerfTier,
) -> GateResult<BTreeMap<String, ThroughputStats>> {
    let rows = tier.pgbench_rows();
    let branches = tier.pgbench_branches();
    let tellers = tier.pgbench_tellers();
    let conc = tier.concurrency();
    let win = tier.window();

    let admin = connect_pg(connstr).await?;
    setup_pgbench_tables(&admin, prefix, rows, branches, tellers).await?;

    let acct_tbl = format!("{prefix}accounts");
    let mut out = BTreeMap::new();
    out.insert(
        "pgbench_select_c1_qps".to_string(),
        bench_pk_select(connstr, &acct_tbl, 1, rows, win).await?,
    );
    out.insert(
        "pgbench_select_c32_qps".to_string(),
        bench_pk_select(connstr, &acct_tbl, conc, rows, win).await?,
    );
    out.insert(
        "raw_2stmt_rc_c1_tps".to_string(),
        bench_raw_2stmt_rc_c1(connstr, &acct_tbl, rows, win).await?,
    );
    out.insert(
        "tpcb_5stmt_c32_sync_off_tps".to_string(),
        bench_tpcb_5stmt(
            connstr,
            prefix,
            TpcbParams {
                clients: conc,
                rows,
                tellers,
                branches,
                sync_on: false,
            },
            win,
        )
        .await?,
    );
    out.insert(
        "tpcb_5stmt_c32_sync_on_tps".to_string(),
        bench_tpcb_5stmt(
            connstr,
            prefix,
            TpcbParams {
                clients: conc,
                rows,
                tellers,
                branches,
                sync_on: true,
            },
            win,
        )
        .await?,
    );
    out.insert(
        "m12_mixed_80_20_c32_ops".to_string(),
        bench_m12_mixed_80_20(connstr, &acct_tbl, conc, rows, win).await?,
    );
    Ok(out)
}

// ============================================================================
// Suite (b): pg35 over PG-wire (all 35 categories + geomean)
// ============================================================================

#[derive(Clone, Copy)]
struct Pg35Expected {
    age_gt_50: usize,
    in_subquery_cnt: usize,
    cte_cnt: usize,
    union_cnt: usize,
    like_between_in_cnt: usize,
}

fn compute_pg35_expected(iters: usize) -> Pg35Expected {
    let regions = ["East", "West", "North", "South", "Central"];
    let mut age_gt_50 = 0usize;
    for i in 1..=200_usize {
        if 18 + (i % 62) > 50 {
            age_gt_50 += 1;
        }
    }

    let updated_orders_limit = (iters + 2).min(500);
    let mut high_val_custs = BTreeSet::new();
    let mut cust_totals = BTreeMap::<usize, i64>::new();
    for oid in 1..=500_usize {
        let cust_id = (oid % 200) + 1;
        let total = if oid <= updated_orders_limit {
            2_i64
        } else {
            50_i64 + i64::try_from(oid % 950).unwrap_or(0)
        };
        if total > 500 && cust_id <= 100 {
            high_val_custs.insert(cust_id);
        }
        *cust_totals.entry(cust_id).or_insert(0) += total;
    }
    let cte_cnt = cust_totals.values().filter(|&&tot| tot > 500).count();

    let mut union_names = BTreeSet::new();
    let mut like_between_in_cnt = 0usize;
    for i in 1..=200_usize {
        let age = 18 + (i % 62);
        let region = regions.get(i % regions.len()).copied().unwrap_or("East");
        if age < 30 || region == "East" {
            union_names.insert(format!("Customer_{i}"));
        }
        let name = format!("Customer_{i}");
        if name.starts_with("Customer_1") && (20..=50).contains(&age) && matches!(region, "East" | "West" | "North") {
            like_between_in_cnt += 1;
        }
    }

    Pg35Expected {
        age_gt_50,
        in_subquery_cnt: high_val_custs.len(),
        cte_cnt,
        union_cnt: union_names.len(),
        like_between_in_cnt,
    }
}

async fn setup_pg35_schema(client: &Client, p: &str) -> GateResult<()> {
    let drops = format!(
        "DROP TABLE IF EXISTS {p}order_items CASCADE;
         DROP TABLE IF EXISTS {p}orders CASCADE;
         DROP TABLE IF EXISTS {p}products CASCADE;
         DROP TABLE IF EXISTS {p}customers CASCADE;
         DROP TABLE IF EXISTS {p}categories CASCADE;
         DROP MATERIALIZED VIEW IF EXISTS {p}bench_mv CASCADE;
         DROP TABLE IF EXISTS {p}bench_alt CASCADE;
         DROP TABLE IF EXISTS {p}bench_trunc CASCADE;
         DROP TABLE IF EXISTS {p}bench_ins CASCADE;
         DROP TABLE IF EXISTS {p}bench_ins_m CASCADE;
         DROP TABLE IF EXISTS {p}bench_ins_s CASCADE;
         DROP TABLE IF EXISTS {p}bench_del CASCADE;
         DROP TABLE IF EXISTS {p}bench_ups CASCADE;"
    );
    client
        .batch_execute(&drops)
        .await
        .map_err(|e| format!("pg35 drops: {e}"))?;

    let ddl = format!(
        "CREATE TABLE {p}customers (id INT PRIMARY KEY, name TEXT, email TEXT, age INT, region TEXT, metadata TEXT, bio TEXT);
         CREATE TABLE {p}products (product_id INT PRIMARY KEY, name TEXT, category TEXT, price INT, description TEXT);
         CREATE TABLE {p}orders (order_id INT PRIMARY KEY, customer_id INT, order_date TEXT, status TEXT, total INT);
         CREATE TABLE {p}order_items (item_id INT PRIMARY KEY, order_id INT, product_id INT, quantity INT, unit_price INT);
         CREATE TABLE {p}categories (cat_id INT PRIMARY KEY, name TEXT, parent_id INT);
         CREATE INDEX {p}idx_cust_age ON {p}customers(age);
         CREATE INDEX {p}idx_ord_cust ON {p}orders(customer_id);
         CREATE INDEX {p}idx_oi_ord ON {p}order_items(order_id);"
    );
    client.batch_execute(&ddl).await.map_err(|e| format!("pg35 ddl: {e}"))
}

async fn seed_pg35_data(client: &Client, p: &str) -> GateResult<()> {
    let regions = ["East", "West", "North", "South", "Central"];
    let statuses = ["pending", "shipped", "delivered", "cancelled"];
    let cats = ["Electronics", "Books", "Clothing", "Food", "Sports"];

    let mut cust_sql = format!("INSERT INTO {p}customers VALUES ");
    for i in 1..=200_usize {
        if i > 1 {
            cust_sql.push(',');
        }
        let region = regions.get(i % regions.len()).copied().unwrap_or("East");
        let age = 18 + (i % 62);
        let tier = if i % 3 == 0 { "gold" } else { "silver" };
        let _ = write!(
            cust_sql,
            "({i}, 'Customer_{i}', 'c{i}@test.com', {age}, '{region}', '{{\"tier\":\"{tier}\"}}', 'Bio for customer {i}')"
        );
    }
    client
        .batch_execute(&cust_sql)
        .await
        .map_err(|e| format!("pg35 seed customers: {e}"))?;

    let mut prod_sql = format!("INSERT INTO {p}products VALUES ");
    for i in 1..=50_usize {
        if i > 1 {
            prod_sql.push(',');
        }
        let cat = cats.get(i % cats.len()).copied().unwrap_or("Electronics");
        let _ = write!(
            prod_sql,
            "({i}, 'Product_{i}', '{cat}', {}, 'Description {i}')",
            10 + (i % 990)
        );
    }
    client
        .batch_execute(&prod_sql)
        .await
        .map_err(|e| format!("pg35 seed products: {e}"))?;

    let mut ord_sql = format!("INSERT INTO {p}orders VALUES ");
    for i in 1..=500_usize {
        if i > 1 {
            ord_sql.push(',');
        }
        let cust_id = (i % 200) + 1;
        let status = statuses.get(i % statuses.len()).copied().unwrap_or("pending");
        let _ = write!(
            ord_sql,
            "({i}, {cust_id}, '2024-{:02}-{:02}', '{status}', {})",
            (i % 12) + 1,
            (i % 28) + 1,
            50 + (i % 950)
        );
    }
    client
        .batch_execute(&ord_sql)
        .await
        .map_err(|e| format!("pg35 seed orders: {e}"))?;

    let mut item_sql = format!("INSERT INTO {p}order_items VALUES ");
    for i in 1..=1000_usize {
        if i > 1 {
            item_sql.push(',');
        }
        let ord_id = (i % 500) + 1;
        let prod_id = (i % 50) + 1;
        let _ = write!(
            item_sql,
            "({i}, {ord_id}, {prod_id}, {}, {})",
            1 + (i % 10),
            5 + (i % 100)
        );
    }
    client
        .batch_execute(&item_sql)
        .await
        .map_err(|e| format!("pg35 seed order_items: {e}"))?;

    let cat_names = [
        "Electronics",
        "Books",
        "Clothing",
        "Food",
        "Sports",
        "Phones",
        "Laptops",
        "Tablets",
        "Fiction",
        "NonFiction",
        "Shirts",
        "Pants",
        "Shoes",
        "Snacks",
        "Drinks",
        "Soccer",
        "Tennis",
        "Swimming",
        "Camping",
        "Cycling",
    ];
    let mut cat_sql = format!("INSERT INTO {p}categories VALUES ");
    for (i, name) in cat_names.iter().enumerate() {
        if i > 0 {
            cat_sql.push(',');
        }
        let cat_id = i + 1;
        if i < 5 {
            let _ = write!(cat_sql, "({cat_id}, '{name}', NULL)");
        } else {
            let _ = write!(cat_sql, "({cat_id}, '{name}', {})", (i % 5) + 1);
        }
    }
    client
        .batch_execute(&cat_sql)
        .await
        .map_err(|e| format!("pg35 seed categories: {e}"))
}

async fn time_pg35_cell<F, Fut>(iters: usize, label: &str, mut body: F) -> GateResult<f64>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = GateResult<()>>,
{
    for i in iters..iters + 2 {
        body(i).await.map_err(|e| format!("pg35 {label} warmup {i}: {e}"))?;
    }
    let mut samples = Vec::with_capacity(iters);
    for i in 0..iters {
        let t0 = Instant::now();
        body(i).await.map_err(|e| format!("pg35 {label} iter {i}: {e}"))?;
        samples.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
    }
    Ok(median_us(&samples))
}

fn parse_work_mem_kib(raw: &str) -> GateResult<u64> {
    let s = raw.trim().to_ascii_lowercase();
    for (suffix, mult) in [("gb", 1024 * 1024), ("mb", 1024), ("kb", 1), ("", 1)] {
        if let Some(num) = s.strip_suffix(suffix) {
            if let Ok(val) = num.trim().parse::<u64>() {
                return Ok(val.saturating_mul(mult));
            }
        }
    }
    Err(format!("unrecognized work_mem string {raw:?}"))
}

async fn setup_pg35_helpers(client: &Client, p: &str, iters: usize) -> GateResult<()> {
    client
        .batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS {p}bench_alt (id INT PRIMARY KEY, base TEXT);
             CREATE MATERIALIZED VIEW {p}bench_mv AS SELECT region, COUNT(*) as cnt FROM {p}customers GROUP BY region;
             CREATE TABLE IF NOT EXISTS {p}bench_trunc (id INT, val TEXT);
             CREATE TABLE IF NOT EXISTS {p}bench_ins (id INT PRIMARY KEY, val TEXT);
             CREATE TABLE IF NOT EXISTS {p}bench_ins_m (id INT PRIMARY KEY, val TEXT);
             CREATE TABLE IF NOT EXISTS {p}bench_ins_s (id INT PRIMARY KEY, name TEXT);
             CREATE TABLE IF NOT EXISTS {p}bench_del (id INT PRIMARY KEY, val TEXT);
             CREATE TABLE IF NOT EXISTS {p}bench_ups (id INT PRIMARY KEY, val TEXT, counter INT);"
        ))
        .await
        .map_err(|e| format!("pg35 helper tables: {e}"))?;

    for i in 0..(iters + 2) {
        client
            .batch_execute(&format!("CREATE TABLE IF NOT EXISTS {p}bench_drop_{i} (id INT)"))
            .await
            .map_err(|e| format!("pg35 pre-create drop table: {e}"))?;
        client
            .execute(&format!("INSERT INTO {p}bench_del VALUES ({i}, 'd{i}')"), &[])
            .await
            .map_err(|e| format!("pg35 pre-insert del: {e}"))?;
    }
    for i in 0..30_usize {
        client
            .execute(&format!("INSERT INTO {p}bench_ups VALUES ({i}, 'orig', 0)"), &[])
            .await
            .map_err(|e| format!("pg35 pre-insert ups: {e}"))?;
    }
    Ok(())
}

async fn run_pg35_ddl(client: &Client, p: &str, iters: usize, out: &mut BTreeMap<String, f64>) -> GateResult<()> {
    out.insert(
        "CREATE TABLE".into(),
        time_pg35_cell(iters, "CREATE TABLE", |i| async move {
            client
                .batch_execute(&format!(
                    "CREATE TABLE IF NOT EXISTS {p}bench_ct_{i} (id INT PRIMARY KEY, val TEXT)"
                ))
                .await
                .map_err(|e| e.to_string())?;
            client
                .batch_execute(&format!("DROP TABLE IF EXISTS {p}bench_ct_{i}"))
                .await
                .map_err(|e| e.to_string())
        })
        .await?,
    );
    out.insert(
        "CREATE INDEX".into(),
        time_pg35_cell(iters, "CREATE INDEX", |i| async move {
            client
                .batch_execute(&format!(
                    "CREATE INDEX IF NOT EXISTS {p}bench_idx_{i} ON {p}customers(name)"
                ))
                .await
                .map_err(|e| e.to_string())?;
            client
                .batch_execute(&format!("DROP INDEX IF EXISTS {p}bench_idx_{i}"))
                .await
                .map_err(|e| e.to_string())
        })
        .await?,
    );
    out.insert(
        "ALTER TABLE".into(),
        time_pg35_cell(iters, "ALTER TABLE", |i| async move {
            client
                .batch_execute(&format!("ALTER TABLE {p}bench_alt ADD COLUMN col_{i} TEXT"))
                .await
                .map_err(|e| e.to_string())?;
            client
                .batch_execute(&format!("ALTER TABLE {p}bench_alt DROP COLUMN col_{i}"))
                .await
                .map_err(|e| e.to_string())
        })
        .await?,
    );
    out.insert(
        "DROP TABLE".into(),
        time_pg35_cell(iters, "DROP TABLE", |i| async move {
            client
                .batch_execute(&format!("DROP TABLE IF EXISTS {p}bench_drop_{i}"))
                .await
                .map_err(|e| e.to_string())
        })
        .await?,
    );
    out.insert(
        "CREATE/DROP VIEW".into(),
        time_pg35_cell(iters, "CREATE/DROP VIEW", |i| async move {
            client
                .batch_execute(&format!(
                    "CREATE VIEW {p}bench_v_{i} AS SELECT id, name FROM {p}customers WHERE age > 30"
                ))
                .await
                .map_err(|e| e.to_string())?;
            client
                .batch_execute(&format!("DROP VIEW IF EXISTS {p}bench_v_{i}"))
                .await
                .map_err(|e| e.to_string())
        })
        .await?,
    );
    out.insert(
        "REFRESH MATVIEW".into(),
        time_pg35_cell(iters, "REFRESH MATVIEW", |_| async move {
            client
                .batch_execute(&format!("REFRESH MATERIALIZED VIEW {p}bench_mv"))
                .await
                .map_err(|e| e.to_string())?;
            let cnt = query_i64_sum(client, &format!("SELECT COUNT(*) FROM {p}bench_mv")).await?;
            if cnt != 5 {
                return Err(format!("expected 5 matview rows, got {cnt}"));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "TRUNCATE".into(),
        time_pg35_cell(iters, "TRUNCATE", |_| async move {
            for j in 0..5_usize {
                let n = client
                    .execute(&format!("INSERT INTO {p}bench_trunc VALUES ({j}, 'x')"), &[])
                    .await
                    .map_err(|e| e.to_string())?;
                if n != 1 {
                    return Err(format!("truncate insert affected {n}"));
                }
            }
            client
                .batch_execute(&format!("TRUNCATE {p}bench_trunc"))
                .await
                .map_err(|e| e.to_string())?;
            let cnt = query_i64_sum(client, &format!("SELECT COUNT(*) FROM {p}bench_trunc")).await?;
            if cnt != 0 {
                return Err(format!("expected 0 rows after truncate, got {cnt}"));
            }
            Ok(())
        })
        .await?,
    );
    Ok(())
}

async fn run_pg35_dml(client: &Client, p: &str, iters: usize, out: &mut BTreeMap<String, f64>) -> GateResult<()> {
    out.insert(
        "INSERT single".into(),
        time_pg35_cell(iters, "INSERT single", |i| async move {
            let n = client
                .execute(
                    &format!("INSERT INTO {p}bench_ins VALUES ({}, 'v{i}')", 10_000 + i),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if n != 1 {
                return Err(format!("INSERT single affected {n}"));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "INSERT multi-row".into(),
        time_pg35_cell(iters, "INSERT multi-row", |i| async move {
            let base = 20_000 + i * 10;
            let mut sql = format!("INSERT INTO {p}bench_ins_m VALUES ");
            for j in 0..10_usize {
                if j > 0 {
                    sql.push(',');
                }
                let _ = write!(sql, "({}, 'b{j}')", base + j);
            }
            let n = client.execute(&sql, &[]).await.map_err(|e| e.to_string())?;
            if n != 10 {
                return Err(format!("INSERT multi-row affected {n}, expected 10"));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "INSERT..SELECT".into(),
        time_pg35_cell(iters, "INSERT..SELECT", |i| async move {
            let off = 30_000 + i * 10;
            let n = client
                .execute(
                    &format!("INSERT INTO {p}bench_ins_s SELECT id + {off}, name FROM {p}customers WHERE id <= 10"),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if n != 10 {
                return Err(format!("INSERT..SELECT affected {n}, expected 10"));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "UPDATE point".into(),
        time_pg35_cell(iters, "UPDATE point", |i| async move {
            let id = (i % 200) + 1;
            let n = client
                .execute(&format!("UPDATE {p}customers SET age = age + 0 WHERE id = {id}"), &[])
                .await
                .map_err(|e| e.to_string())?;
            if n != 1 {
                return Err(format!("UPDATE point affected {n}"));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "DELETE point".into(),
        time_pg35_cell(iters, "DELETE point", |i| async move {
            let n = client
                .execute(&format!("DELETE FROM {p}bench_del WHERE id = {i}"), &[])
                .await
                .map_err(|e| e.to_string())?;
            if n != 1 {
                return Err(format!("DELETE point affected {n}"));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "UPSERT".into(),
        time_pg35_cell(iters, "UPSERT", |i| async move {
            let id = i % 30;
            let n = client
                .execute(
                    &format!(
                        "INSERT INTO {p}bench_ups VALUES ({id}, 'new', 1) \
                         ON CONFLICT (id) DO UPDATE SET counter = {p}bench_ups.counter + 1"
                    ),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if n != 1 {
                return Err(format!("UPSERT affected {n}"));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "UPDATE+subquery".into(),
        time_pg35_cell(iters, "UPDATE+subquery", |i| async move {
            let id = (i % 500) + 1;
            let n = client
                .execute(
                    &format!(
                        "UPDATE {p}orders SET total = (SELECT COUNT(*) FROM {p}order_items WHERE order_id = {id}) \
                         WHERE order_id = {id}"
                    ),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if n != 1 {
                return Err(format!("UPDATE+subquery affected {n}"));
            }
            Ok(())
        })
        .await?,
    );
    Ok(())
}

async fn run_pg35_queries_a(
    client: &Client,
    p: &str,
    iters: usize,
    exp: Pg35Expected,
    out: &mut BTreeMap<String, f64>,
) -> GateResult<()> {
    out.insert(
        "Point lookup".into(),
        time_pg35_cell(iters, "Point lookup", |i| async move {
            let id = (i % 200) + 1;
            let rows = client
                .query(&format!("SELECT * FROM {p}customers WHERE id = {id}"), &[])
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != 1 {
                return Err(format!("Point lookup returned {} rows", rows.len()));
            }
            let got_id: i32 = rows
                .first()
                .ok_or("missing row")?
                .try_get(0)
                .map_err(|e| e.to_string())?;
            if usize::try_from(got_id).ok() != Some(id) {
                return Err(format!("Point lookup returned id={got_id}, expected {id}"));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "Full scan+filter".into(),
        time_pg35_cell(iters, "Full scan+filter", |_| async move {
            let rows = client
                .query(&format!("SELECT * FROM {p}customers WHERE age > 50"), &[])
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != exp.age_gt_50 {
                return Err(format!(
                    "Full scan+filter got {}, expected {}",
                    rows.len(),
                    exp.age_gt_50
                ));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "Aggregation".into(),
        time_pg35_cell(iters, "Aggregation", |_| async move {
            let rows = client
                .query(
                    &format!("SELECT region, COUNT(*), SUM(age), AVG(age) FROM {p}customers GROUP BY region HAVING COUNT(*) > 10"),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != 5 {
                return Err(format!("Aggregation got {}, expected 5", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "INNER JOIN".into(),
        time_pg35_cell(iters, "INNER JOIN", |i| async move {
            let id = (i % 200) + 1;
            let expected_orders = (1..=500_usize).filter(|o| (o % 200) + 1 == id).count();
            let rows = client
                .query(
                    &format!("SELECT c.name, o.order_id, o.total FROM {p}customers c INNER JOIN {p}orders o ON c.id = o.customer_id WHERE c.id = {id}"),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != expected_orders {
                return Err(format!("INNER JOIN got {}, expected {expected_orders}", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "LEFT JOIN".into(),
        time_pg35_cell(iters, "LEFT JOIN", |i| async move {
            let id = (i % 200) + 1;
            let expected_orders = (1..=500_usize).filter(|o| (o % 200) + 1 == id).count().max(1);
            let rows = client
                .query(
                    &format!("SELECT c.name, o.order_id FROM {p}customers c LEFT JOIN {p}orders o ON c.id = o.customer_id WHERE c.id = {id}"),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != expected_orders {
                return Err(format!("LEFT JOIN got {}, expected {expected_orders}", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "4-table JOIN".into(),
        time_pg35_cell(iters, "4-table JOIN", |i| async move {
            let id = (i % 200) + 1;
            let expected_items = (1..=500_usize).filter(|o| (o % 200) + 1 == id).count() * 2;
            let rows = client
                .query(
                    &format!(
                        "SELECT c.name, o.order_id, oi.quantity, p.name \
                         FROM {p}customers c \
                         INNER JOIN {p}orders o ON c.id = o.customer_id \
                         INNER JOIN {p}order_items oi ON o.order_id = oi.order_id \
                         INNER JOIN {p}products p ON oi.product_id = p.product_id \
                         WHERE c.id = {id}"
                    ),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != expected_items {
                return Err(format!("4-table JOIN got {}, expected {expected_items}", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    Ok(())
}

async fn run_pg35_queries_b(
    client: &Client,
    p: &str,
    iters: usize,
    exp: Pg35Expected,
    out: &mut BTreeMap<String, f64>,
) -> GateResult<()> {
    out.insert(
        "Scalar subquery".into(),
        time_pg35_cell(iters, "Scalar subquery", |_| async move {
            let rows = client
                .query(
                    &format!("SELECT name, (SELECT COUNT(*) FROM {p}orders WHERE customer_id = {p}customers.id) AS order_count FROM {p}customers WHERE id <= 20"),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != 20 {
                return Err(format!("Scalar subquery got {}", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "EXISTS subquery".into(),
        time_pg35_cell(iters, "EXISTS subquery", |_| async move {
            let rows = client
                .query(
                    &format!("SELECT name FROM {p}customers WHERE EXISTS(SELECT 1 FROM {p}orders WHERE customer_id = {p}customers.id) AND id + 0 <= 50"),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != 50 {
                return Err(format!("EXISTS subquery got {}, expected 50", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "IN subquery".into(),
        time_pg35_cell(iters, "IN subquery", |_| async move {
            let rows = client
                .query(
                    &format!("SELECT name FROM {p}customers WHERE id IN (SELECT customer_id FROM {p}orders WHERE total > 500) AND id <= 100"),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != exp.in_subquery_cnt {
                return Err(format!("IN subquery got {}, expected {}", rows.len(), exp.in_subquery_cnt));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "CTE".into(),
        time_pg35_cell(iters, "CTE", |_| async move {
            let rows = client
                .query(
                    &format!(
                        "WITH high_value AS (SELECT customer_id, SUM(total) as total_spent FROM {p}orders GROUP BY customer_id HAVING SUM(total) > 500) \
                         SELECT c.name, hv.total_spent FROM {p}customers c JOIN high_value hv ON c.id = hv.customer_id"
                    ),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != exp.cte_cnt {
                return Err(format!("CTE got {}, expected {}", rows.len(), exp.cte_cnt));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "Recursive CTE".into(),
        time_pg35_cell(iters, "Recursive CTE", |_| async move {
            let rows = client
                .query(
                    &format!(
                        "WITH RECURSIVE cat_tree AS (\
                         SELECT cat_id, name, parent_id, 0 AS depth FROM {p}categories WHERE parent_id IS NULL \
                         UNION ALL \
                         SELECT c.cat_id, c.name, c.parent_id, ct.depth + 1 FROM {p}categories c JOIN cat_tree ct ON c.parent_id = ct.cat_id\
                         ) SELECT * FROM cat_tree"
                    ),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != 20 {
                return Err(format!("Recursive CTE got {}, expected 20", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "Window funcs".into(),
        time_pg35_cell(iters, "Window funcs", |_| async move {
            let rows = client
                .query(
                    &format!(
                        "SELECT name, age, region, \
                         ROW_NUMBER() OVER (PARTITION BY region ORDER BY age DESC, id ASC) as rn, \
                         RANK() OVER (PARTITION BY region ORDER BY age DESC) as rnk, \
                         SUM(age) OVER (PARTITION BY region) as region_total \
                         FROM {p}customers WHERE id <= 100"
                    ),
                    &[],
                )
                .await
                .map_err(|e| fmt_pg_err(&e))?;
            if rows.len() != 100 {
                return Err(format!("Window funcs got {}, expected 100", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    Ok(())
}

async fn run_pg35_queries_c(
    client: &Client,
    p: &str,
    iters: usize,
    exp: Pg35Expected,
    out: &mut BTreeMap<String, f64>,
) -> GateResult<()> {
    out.insert(
        "UNION".into(),
        time_pg35_cell(iters, "UNION", |_| async move {
            let rows = client
                .query(
                    &format!("SELECT name FROM {p}customers WHERE age < 30 UNION SELECT name FROM {p}customers WHERE region = 'East'"),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != exp.union_cnt {
                return Err(format!("UNION got {}, expected {}", rows.len(), exp.union_cnt));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "DISTINCT".into(),
        time_pg35_cell(iters, "DISTINCT", |_| async move {
            let rows = client
                .query(&format!("SELECT DISTINCT region FROM {p}customers"), &[])
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != 5 {
                return Err(format!("DISTINCT got {}, expected 5", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "ORDER+LIMIT".into(),
        time_pg35_cell(iters, "ORDER+LIMIT", |i| async move {
            let off = (i % 50) * 10;
            let rows = client
                .query(
                    &format!("SELECT * FROM {p}customers ORDER BY age DESC, name ASC LIMIT 20 OFFSET {off}"),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            let expected_len = 200_usize.saturating_sub(off).min(20);
            if rows.len() != expected_len {
                return Err(format!("ORDER+LIMIT got {}, expected {expected_len}", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "CASE expr".into(),
        time_pg35_cell(iters, "CASE expr", |_| async move {
            let rows = client
                .query(
                    &format!("SELECT name, CASE WHEN age < 25 THEN 'young' WHEN age < 50 THEN 'middle' ELSE 'senior' END AS age_group FROM {p}customers WHERE id <= 100"),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != 100 {
                return Err(format!("CASE expr got {}, expected 100", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "LIKE/BETWEEN/IN".into(),
        time_pg35_cell(iters, "LIKE/BETWEEN/IN", |_| async move {
            let rows = client
                .query(
                    &format!("SELECT * FROM {p}customers WHERE name LIKE 'Customer_1%' AND age BETWEEN 20 AND 50 AND region IN ('East', 'West', 'North')"),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != exp.like_between_in_cnt {
                return Err(format!("LIKE/BETWEEN/IN got {}, expected {}", rows.len(), exp.like_between_in_cnt));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "String ops".into(),
        time_pg35_cell(iters, "String ops", |_| async move {
            let rows = client
                .query(
                    &format!(
                        "SELECT id, name, LENGTH(bio) as bio_len FROM {p}customers WHERE bio IS NOT NULL AND id <= 100"
                    ),
                    &[],
                )
                .await
                .map_err(|e| e.to_string())?;
            if rows.len() != 100 {
                return Err(format!("String ops got {}, expected 100", rows.len()));
            }
            Ok(())
        })
        .await?,
    );
    Ok(())
}

async fn run_pg35_control(
    client: &Client,
    p: &str,
    iters: usize,
    is_pg_ref: bool,
    out: &mut BTreeMap<String, f64>,
) -> GateResult<()> {
    out.insert(
        "Transaction ctl".into(),
        time_pg35_cell(iters, "Transaction ctl", |_| async move {
            client.batch_execute("BEGIN").await.map_err(|e| e.to_string())?;
            client.batch_execute("SAVEPOINT sp1").await.map_err(|e| e.to_string())?;
            let n = client
                .execute(&format!("INSERT INTO {p}bench_ins VALUES (99999, 'txn')"), &[])
                .await
                .map_err(|e| e.to_string())?;
            if n != 1 {
                return Err(format!("Transaction ctl insert affected {n}"));
            }
            client
                .batch_execute("ROLLBACK TO SAVEPOINT sp1")
                .await
                .map_err(|e| e.to_string())?;
            client.batch_execute("COMMIT").await.map_err(|e| e.to_string())?;
            let check = query_i64_sum(client, &format!("SELECT COUNT(*) FROM {p}bench_ins WHERE id = 99999")).await?;
            if check != 0 {
                return Err(format!("savepoint rollback leaked row: count={check}"));
            }
            Ok(())
        })
        .await?,
    );
    out.insert(
        "Prepared stmts".into(),
        time_pg35_cell(iters, "Prepared stmts", |i| async move {
            let name = format!("{p}bench_s_{i}");
            let prep_sql = if is_pg_ref {
                format!("PREPARE {name} (int) AS SELECT * FROM {p}customers WHERE id = $1")
            } else {
                format!("PREPARE {name} AS SELECT * FROM {p}customers WHERE id = $1")
            };
            client.simple_query(&prep_sql).await.map_err(|e| e.to_string())?;
            let exec_sql = if is_pg_ref {
                format!("EXECUTE {name} (42)")
            } else {
                format!("EXECUTE {name}(42)")
            };
            let msgs = client.simple_query(&exec_sql).await.map_err(|e| e.to_string())?;
            let found_42 = msgs.iter().any(|m| {
                if let SimpleQueryMessage::Row(row) = m {
                    row.get(0) == Some("42") && row.get(1) == Some("Customer_42")
                } else {
                    false
                }
            });
            if !found_42 {
                return Err("EXECUTE did not return Customer_42".to_string());
            }
            client
                .simple_query(&format!("DEALLOCATE {name}"))
                .await
                .map_err(|e| e.to_string())?;
            Ok(())
        })
        .await?,
    );
    out.insert(
        "SET/SHOW/RESET".into(),
        time_pg35_cell(iters, "SET/SHOW/RESET", |_| async move {
            let set_sql = if is_pg_ref {
                "SET work_mem = '8MB'"
            } else {
                "SET work_mem = '8192'"
            };
            client.batch_execute(set_sql).await.map_err(|e| e.to_string())?;
            let row = client
                .query_one("SHOW work_mem", &[])
                .await
                .map_err(|e| e.to_string())?;
            let val: String = row.try_get(0).map_err(|e| e.to_string())?;
            let kib = parse_work_mem_kib(&val)?;
            if kib != 8192 {
                return Err(format!("SHOW work_mem expected 8192 KiB, got {kib} ({val:?})"));
            }
            client
                .batch_execute("RESET work_mem")
                .await
                .map_err(|e| e.to_string())?;
            Ok(())
        })
        .await?,
    );
    Ok(())
}

fn pg35_slug(category: &str) -> String {
    let mut slug = String::from("pg35_");
    let mut prev_us = true;
    for ch in category.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            prev_us = false;
        } else if !prev_us {
            slug.push('_');
            prev_us = true;
        }
    }
    if slug.ends_with('_') {
        slug.pop();
    }
    slug.push_str("_us");
    slug
}

async fn run_pg35_suite_for_target(
    connstr: &str,
    prefix: &str,
    tier: PerfTier,
    is_pg_ref: bool,
) -> GateResult<BTreeMap<String, f64>> {
    let iters = tier.pg35_iters();
    let client = connect_pg(connstr).await?;
    setup_pg35_schema(&client, prefix).await?;
    seed_pg35_data(&client, prefix).await?;
    setup_pg35_helpers(&client, prefix, iters).await?;
    let exp = compute_pg35_expected(iters);

    let mut out = BTreeMap::new();
    run_pg35_ddl(&client, prefix, iters, &mut out).await?;
    run_pg35_dml(&client, prefix, iters, &mut out).await?;
    run_pg35_queries_a(&client, prefix, iters, exp, &mut out).await?;
    run_pg35_queries_b(&client, prefix, iters, exp, &mut out).await?;
    run_pg35_queries_c(&client, prefix, iters, exp, &mut out).await?;
    run_pg35_control(&client, prefix, iters, is_pg_ref, &mut out).await?;
    Ok(out)
}

// ============================================================================
// Suite (c): 1m_row (COPY FROM STDIN, CREATE INDEX, and 15 canonical workloads)
// ============================================================================

async fn setup_1m_row_and_measure_copy(
    connstr: &str,
    prefix: &str,
    rows: usize,
    branches: usize,
    tellers: usize,
) -> GateResult<ThroughputStats> {
    let client = connect_pg(connstr).await?;
    let ddl = format!(
        "DROP TABLE IF EXISTS {prefix}m1_history CASCADE;
         DROP TABLE IF EXISTS {prefix}m1_accounts CASCADE;
         DROP TABLE IF EXISTS {prefix}m1_tellers CASCADE;
         DROP TABLE IF EXISTS {prefix}m1_branches CASCADE;
         CREATE TABLE {prefix}m1_branches (bid INT PRIMARY KEY, bbalance BIGINT NOT NULL, filler CHAR(88));
         CREATE TABLE {prefix}m1_tellers (tid INT PRIMARY KEY, bid INT NOT NULL, tbalance BIGINT NOT NULL, filler CHAR(84));
         CREATE TABLE {prefix}m1_accounts (
             aid INT PRIMARY KEY,
             bid INT NOT NULL,
             abalance BIGINT NOT NULL,
             score INT,
             ext_code INT NOT NULL,
             region_grp TEXT,
             filler CHAR(64) NOT NULL
         );
         CREATE TABLE {prefix}m1_history (tid INT, bid INT, aid INT, delta BIGINT, mtime TIMESTAMP);"
    );
    client
        .batch_execute(&ddl)
        .await
        .map_err(|e| format!("1m_row DDL: {e}"))?;

    let mut branch_sql = format!("INSERT INTO {prefix}m1_branches VALUES ");
    for bid in 1..=branches {
        if bid > 1 {
            branch_sql.push(',');
        }
        let _ = write!(branch_sql, "({bid}, 0, 'b')");
    }
    client
        .batch_execute(&branch_sql)
        .await
        .map_err(|e| format!("1m_row branches: {e}"))?;

    let mut teller_sql = format!("INSERT INTO {prefix}m1_tellers VALUES ");
    for tid in 1..=tellers {
        if tid > 1 {
            teller_sql.push(',');
        }
        let bid = ((tid - 1) % branches) + 1;
        let _ = write!(teller_sql, "({tid}, {bid}, 0, 't')");
    }
    client
        .batch_execute(&teller_sql)
        .await
        .map_err(|e| format!("1m_row tellers: {e}"))?;

    let t0 = Instant::now();
    let sink = client
        .copy_in(&format!("COPY {prefix}m1_accounts FROM STDIN"))
        .await
        .map_err(|e| format!("1m_row copy_in start: {e}"))?;
    pin_mut!(sink);
    let mut chunk = String::with_capacity(512 * 1024);
    for aid in 1..=rows {
        let bid = ((aid - 1) % branches) + 1;
        let abalance = (aid * 73) % 100_000;
        let score = (aid * 97) % 50_000;
        let ext_code = aid * 10;
        let region = if aid % 10 == 0 {
            "\\N"
        } else {
            match aid % 3 {
                0 => "us-west",
                1 => "eu-central",
                _ => "ap-south",
            }
        };
        if aid % 1_000 == 0 {
            let _ = writeln!(chunk, "{aid}\t{bid}\t{abalance}\t\\N\t{ext_code}\t{region}\tpad");
        } else {
            let _ = writeln!(chunk, "{aid}\t{bid}\t{abalance}\t{score}\t{ext_code}\t{region}\tpad");
        }
        if aid % 10_000 == 0 || aid == rows {
            sink.as_mut()
                .send(Bytes::from(std::mem::take(&mut chunk)))
                .await
                .map_err(|e| format!("1m_row copy_in send: {e}"))?;
        }
    }
    let copied = sink.finish().await.map_err(|e| format!("1m_row copy_in finish: {e}"))?;
    let elapsed_secs = t0.elapsed().as_secs_f64().max(1e-6);
    if usize::try_from(copied).ok() != Some(rows) {
        return Err(format!("1m_row COPY expected {rows}, got {copied}"));
    }

    let count = query_i64_sum(&client, &format!("SELECT COUNT(*) FROM {prefix}m1_accounts")).await?;
    if usize::try_from(count).ok() != Some(rows) {
        return Err(format!("1m_row COUNT(*) expected {rows}, got {count}"));
    }
    client
        .batch_execute(&format!(
            "CREATE INDEX {prefix}idx_m1_bal ON {prefix}m1_accounts(abalance)"
        ))
        .await
        .map_err(|e| format!("1m_row CREATE INDEX: {e}"))?;

    Ok(ThroughputStats {
        ops: copied,
        elapsed_secs,
        rate: (copied as f64) / elapsed_secs,
        p50_us: 0.0,
        p95_us: 0.0,
    })
}

async fn bench_single_prepared_query<F, V>(
    connstr: &str,
    sql: &str,
    param_types: &[Type],
    win: BenchWindow,
    mut step_fn: F,
    mut verify_fn: V,
) -> GateResult<ThroughputStats>
where
    F: FnMut(usize) -> Vec<ParamVal> + Send,
    V: FnMut(usize, &[Row]) -> GateResult<()> + Send,
{
    let client = connect_pg(connstr).await?;
    let stmt = client
        .prepare_typed(sql, param_types)
        .await
        .map_err(|e| format!("prepare ({sql}): {e}"))?;

    let warmup_start = Instant::now();
    let mut step = 0usize;
    while step < 4 || warmup_start.elapsed() < win.warmup {
        let params = step_fn(step);
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(ParamVal::as_sql).collect();
        let rows = client
            .query(&stmt, &refs)
            .await
            .map_err(|e| format!("warmup query ({sql}): {e}"))?;
        verify_fn(step, &rows)?;
        step += 1;
        if step >= 4 && warmup_start.elapsed() >= win.warmup {
            break;
        }
    }

    let mut lats = Vec::with_capacity(16_384);
    let t0 = Instant::now();
    loop {
        let params = step_fn(step);
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(ParamVal::as_sql).collect();
        let q0 = Instant::now();
        let rows = client
            .query(&stmt, &refs)
            .await
            .map_err(|e| format!("timed query ({sql}): {e}"))?;
        let elapsed_us = q0.elapsed().as_nanos() as f64 / 1_000.0;
        verify_fn(step, &rows)?;
        lats.push(elapsed_us);
        step += 1;
        if t0.elapsed() >= win.duration {
            break;
        }
    }
    let elapsed_secs = t0.elapsed().as_secs_f64().max(1e-6);
    lats.sort_by(f64::total_cmp);
    let ops = lats.len() as u64;
    Ok(ThroughputStats {
        ops,
        elapsed_secs,
        rate: (ops as f64) / elapsed_secs,
        p50_us: percentile_us(&lats, 50, 100),
        p95_us: percentile_us(&lats, 95, 100),
    })
}

async fn run_1m_row_art_cells(
    connstr: &str,
    table: &str,
    rows: usize,
    win: BenchWindow,
    out: &mut BTreeMap<String, ThroughputStats>,
) -> GateResult<()> {
    out.insert(
        "m4_desc_secidx_limit20_qps".into(),
        bench_single_prepared_query(
            connstr,
            &format!(
                "SELECT aid, abalance FROM {table} WHERE abalance <= $1 ORDER BY abalance DESC NULLS LAST LIMIT 20"
            ),
            &[Type::INT8],
            win,
            |step| {
                let bound = 50_000_i64 + i64::try_from((step * 7) % 45_000).unwrap_or(0);
                vec![ParamVal::Int8(bound)]
            },
            |_step, res| {
                if res.len() != 20 {
                    return Err(format!("m4 expected 20 rows, got {}", res.len()));
                }
                Ok(())
            },
        )
        .await?,
    );

    let max_base = rows.saturating_sub(5_001).max(1);
    out.insert(
        "m5_range_topk_qps".into(),
        bench_single_prepared_query(
            connstr,
            &format!(
                "SELECT aid, score FROM {table} WHERE aid BETWEEN $1 AND $2 ORDER BY score DESC NULLS LAST LIMIT 20"
            ),
            &[Type::INT4, Type::INT4],
            win,
            move |step| {
                let lo = i32::try_from(((step * 997) % max_base) + 1).unwrap_or(1);
                vec![ParamVal::Int4(lo), ParamVal::Int4(lo + 5_000)]
            },
            |_step, res| {
                if res.len() != 20 {
                    return Err(format!("m5 expected 20 rows, got {}", res.len()));
                }
                Ok(())
            },
        )
        .await?,
    );
    Ok(())
}

async fn run_1m_row_smfi_and_plpgsql_cells(
    connstr: &str,
    prefix: &str,
    table: &str,
    rows: usize,
    win: BenchWindow,
    out: &mut BTreeMap<String, ThroughputStats>,
) -> GateResult<()> {
    out.insert(
        "smfi_high_card_hit_qps".into(),
        bench_single_prepared_query(
            connstr,
            &format!("SELECT aid FROM {table} WHERE ext_code = $1"),
            &[Type::INT4],
            win,
            move |step| {
                let aid = i32::try_from(((step * 173) % rows) + 1).unwrap_or(1);
                vec![ParamVal::Int4(aid * 10)]
            },
            move |step, res| {
                let expected_aid = i32::try_from(((step * 173) % rows) + 1).unwrap_or(1);
                if res.len() != 1 {
                    return Err(format!("smfi hit expected 1 row, got {}", res.len()));
                }
                let got: i32 = res
                    .first()
                    .ok_or("missing row")?
                    .try_get(0)
                    .map_err(|e| e.to_string())?;
                if got != expected_aid {
                    return Err(format!("smfi hit got {got}, expected {expected_aid}"));
                }
                Ok(())
            },
        )
        .await?,
    );

    out.insert(
        "smfi_high_card_miss_qps".into(),
        bench_single_prepared_query(
            connstr,
            &format!("SELECT aid FROM {table} WHERE ext_code = $1"),
            &[Type::INT4],
            win,
            |step| {
                let miss = -1_000_000 - i32::try_from(step % 1_000).unwrap_or(0);
                vec![ParamVal::Int4(miss)]
            },
            |_step, res| {
                if !res.is_empty() {
                    return Err(format!("smfi miss expected 0 rows, got {}", res.len()));
                }
                Ok(())
            },
        )
        .await?,
    );

    out.insert(
        "smfi_low_card_null_range_qps".into(),
        bench_single_prepared_query(
            connstr,
            &format!("SELECT aid FROM {table} WHERE region_grp IS NULL AND aid <= $1"),
            &[Type::INT4],
            win,
            |_step| vec![ParamVal::Int4(1024)],
            |_step, res| {
                if res.len() != 102 {
                    return Err(format!("smfi low-card null range expected 102, got {}", res.len()));
                }
                Ok(())
            },
        )
        .await?,
    );

    out.insert(
        "smfi_low_card_limit20_qps".into(),
        bench_single_prepared_query(
            connstr,
            &format!("SELECT aid FROM {table} WHERE region_grp = $1 LIMIT 20"),
            &[Type::TEXT],
            win,
            |_step| vec![ParamVal::Text("us-west".to_string())],
            |_step, res| {
                if res.len() != 20 {
                    return Err(format!("smfi limit20 expected 20, got {}", res.len()));
                }
                Ok(())
            },
        )
        .await?,
    );

    let expected_us_west = i64::try_from((1..=rows).filter(|&aid| aid % 10 != 0 && aid % 3 == 0).count())
        .map_err(|e| format!("count fit i64: {e}"))?;
    out.insert(
        "smfi_low_card_count_star_qps".into(),
        bench_single_prepared_query(
            connstr,
            &format!("SELECT COUNT(*) FROM {table} WHERE region_grp = $1"),
            &[Type::TEXT],
            win,
            |_step| vec![ParamVal::Text("us-west".to_string())],
            move |_step, res| {
                let cnt: i64 = res
                    .first()
                    .ok_or("missing count row")?
                    .try_get(0)
                    .map_err(|e| e.to_string())?;
                if cnt != expected_us_west {
                    return Err(format!("smfi count* got {cnt}, expected {expected_us_west}"));
                }
                Ok(())
            },
        )
        .await?,
    );

    let admin = connect_pg(connstr).await?;
    let fn_name = format!("{prefix}w8_loop_10k");
    admin
        .batch_execute(&format!(
            "CREATE OR REPLACE FUNCTION {fn_name}(n INT) RETURNS BIGINT AS $$
             DECLARE
                 i INT := 0;
                 acc BIGINT := 0;
             BEGIN
                 WHILE i < n LOOP
                     i := i + 1;
                     IF i % 7 = 0 THEN
                         CONTINUE;
                     ELSIF i > 9990 THEN
                         EXIT WHEN i = 9995;
                         acc := acc + i * 2;
                     ELSE
                         acc := acc + i;
                     END IF;
                 END LOOP;
                 RETURN acc;
             END;
             $$ LANGUAGE plpgsql;"
        ))
        .await
        .map_err(|e| format!("create plpgsql fn: {e}"))?;

    let mut expected_loop = 0_i64;
    for step in 1..=10_000_i64 {
        if step % 7 == 0 {
            continue;
        }
        if step > 9990 {
            if step == 9995 {
                break;
            }
            expected_loop += step * 2;
        } else {
            expected_loop += step;
        }
    }

    out.insert(
        "plpgsql_10k_loop_qps".into(),
        bench_single_prepared_query(
            connstr,
            &format!("SELECT {fn_name}($1)"),
            &[Type::INT4],
            win,
            |_step| vec![ParamVal::Int4(10_000)],
            move |_step, res| {
                let got: i64 = res
                    .first()
                    .ok_or("missing plpgsql row")?
                    .try_get(0)
                    .map_err(|e| e.to_string())?;
                if got != expected_loop {
                    return Err(format!("plpgsql got {got}, expected {expected_loop}"));
                }
                Ok(())
            },
        )
        .await?,
    );

    Ok(())
}

async fn run_1m_row_suite_for_target(
    connstr: &str,
    prefix: &str,
    tier: PerfTier,
) -> GateResult<BTreeMap<String, ThroughputStats>> {
    let rows = tier.one_m_rows();
    let branches = 10_usize;
    let tellers = 100_usize;
    let conc = tier.concurrency();
    let win = tier.window();

    let mut out = BTreeMap::new();
    let copy_stats = setup_1m_row_and_measure_copy(connstr, prefix, rows, branches, tellers).await?;
    out.insert("copy_1m_rows_per_sec".into(), copy_stats);

    let acct_tbl = format!("{prefix}m1_accounts");
    out.insert(
        "point_pk_c1_qps".into(),
        bench_pk_select(connstr, &acct_tbl, 1, rows, win).await?,
    );
    out.insert(
        "point_pk_c32_qps".into(),
        bench_pk_select(connstr, &acct_tbl, conc, rows, win).await?,
    );
    out.insert(
        "raw_2stmt_rc_c1_tps".into(),
        bench_raw_2stmt_rc_c1(connstr, &acct_tbl, rows, win).await?,
    );

    let tpcb_prefix = format!("{prefix}m1_");
    out.insert(
        "tpcb_5stmt_c32_sync_off_tps".into(),
        bench_tpcb_5stmt(
            connstr,
            &tpcb_prefix,
            TpcbParams {
                clients: conc,
                rows,
                tellers,
                branches,
                sync_on: false,
            },
            win,
        )
        .await?,
    );
    out.insert(
        "tpcb_5stmt_c32_sync_on_tps".into(),
        bench_tpcb_5stmt(
            connstr,
            &tpcb_prefix,
            TpcbParams {
                clients: conc,
                rows,
                tellers,
                branches,
                sync_on: true,
            },
            win,
        )
        .await?,
    );
    out.insert(
        "m12_mixed_80_20_c32_ops".into(),
        bench_m12_mixed_80_20(connstr, &acct_tbl, conc, rows, win).await?,
    );

    run_1m_row_art_cells(connstr, &acct_tbl, rows, win, &mut out).await?;
    run_1m_row_smfi_and_plpgsql_cells(connstr, prefix, &acct_tbl, rows, win, &mut out).await?;
    Ok(out)
}

// ============================================================================
// Orchestrator & receipt writer
// ============================================================================

fn collect_pgbench_metrics(
    receipt: &mut GateReceipt,
    tier: PerfTier,
    nano_stats: &BTreeMap<String, ThroughputStats>,
    pg_stats: Option<&BTreeMap<String, ThroughputStats>>,
) {
    let rows = Some(tier.pgbench_rows());
    let conc = tier.concurrency();
    let specs: [(&str, &str, Option<usize>); 6] = [
        ("pgbench_select_c1_qps", "qps", Some(1)),
        ("pgbench_select_c32_qps", "qps", Some(conc)),
        ("raw_2stmt_rc_c1_tps", "tps", Some(1)),
        ("tpcb_5stmt_c32_sync_off_tps", "tps", Some(conc)),
        ("tpcb_5stmt_c32_sync_on_tps", "tps", Some(conc)),
        ("m12_mixed_80_20_c32_ops", "ops/s", Some(conc)),
    ];
    for (name, unit, clients) in specs {
        if let Some(&n) = nano_stats.get(name) {
            let p = pg_stats.and_then(|m| m.get(name).copied());
            record_throughput(
                &mut receipt.metrics,
                &mut receipt.suites,
                &MetricSpec {
                    suite: "pgbench",
                    name,
                    unit,
                    clients,
                    rows,
                },
                n,
                p,
            );
        }
    }
}

fn collect_pg35_metrics(
    receipt: &mut GateReceipt,
    tier: PerfTier,
    nano_map: &BTreeMap<String, f64>,
    pg_map: Option<&BTreeMap<String, f64>>,
) {
    const CATEGORIES: [&str; 35] = [
        "CREATE TABLE",
        "CREATE INDEX",
        "ALTER TABLE",
        "DROP TABLE",
        "CREATE/DROP VIEW",
        "REFRESH MATVIEW",
        "TRUNCATE",
        "INSERT single",
        "INSERT multi-row",
        "INSERT..SELECT",
        "UPDATE point",
        "DELETE point",
        "UPSERT",
        "UPDATE+subquery",
        "Point lookup",
        "Full scan+filter",
        "Aggregation",
        "INNER JOIN",
        "LEFT JOIN",
        "4-table JOIN",
        "Scalar subquery",
        "EXISTS subquery",
        "IN subquery",
        "CTE",
        "Recursive CTE",
        "Window funcs",
        "UNION",
        "DISTINCT",
        "ORDER+LIMIT",
        "CASE expr",
        "LIKE/BETWEEN/IN",
        "String ops",
        "Transaction ctl",
        "Prepared stmts",
        "SET/SHOW/RESET",
    ];

    let iters = tier.pg35_iters();
    let mut nano_logs = Vec::with_capacity(CATEGORIES.len());
    let mut pg_logs = Vec::with_capacity(CATEGORIES.len());

    for cat in CATEGORIES {
        let nano_us = nano_map.get(cat).copied().unwrap_or(0.0);
        if nano_us > 0.0 {
            nano_logs.push(nano_us.ln());
        }
        let pg_us = pg_map.and_then(|m| m.get(cat).copied());
        if let Some(p) = pg_us {
            if p > 0.0 {
                pg_logs.push(p.ln());
            }
        }
        let speedup = pg_us.and_then(|p| if nano_us > 0.0 { Some(p / nano_us) } else { None });
        let slug = pg35_slug(cat);
        let rec = MetricRecord {
            suite: "pg35".to_string(),
            name: slug.clone(),
            value: nano_us,
            unit: "us".to_string(),
            higher_is_better: false,
            category: Some(cat.to_string()),
            clients: Some(1),
            rows: None,
            iterations: Some(iters),
            ops: None,
            elapsed_secs: None,
            p50_us: Some(nano_us),
            p95_us: None,
            pg_value: pg_us,
            speedup,
        };
        receipt.metrics.insert(slug.clone(), rec.clone());
        receipt.suites.entry("pg35".to_string()).or_default().insert(slug, rec);
    }

    let nano_geo = if nano_logs.is_empty() {
        0.0
    } else {
        (nano_logs.iter().sum::<f64>() / (nano_logs.len() as f64)).exp()
    };
    let pg_geo = if pg_logs.len() == CATEGORIES.len() {
        Some((pg_logs.iter().sum::<f64>() / (pg_logs.len() as f64)).exp())
    } else {
        None
    };
    let geo_speedup = pg_geo.and_then(|p| if nano_geo > 0.0 { Some(p / nano_geo) } else { None });
    let geo_rec = MetricRecord {
        suite: "pg35".to_string(),
        name: "pg35_geomean_us".to_string(),
        value: nano_geo,
        unit: "us".to_string(),
        higher_is_better: false,
        category: Some("GEOMEAN".to_string()),
        clients: Some(1),
        rows: None,
        iterations: Some(iters),
        ops: None,
        elapsed_secs: None,
        p50_us: Some(nano_geo),
        p95_us: None,
        pg_value: pg_geo,
        speedup: geo_speedup,
    };
    receipt.metrics.insert("pg35_geomean_us".to_string(), geo_rec.clone());
    receipt
        .suites
        .entry("pg35".to_string())
        .or_default()
        .insert("pg35_geomean_us".to_string(), geo_rec);
}

fn collect_1m_row_metrics(
    receipt: &mut GateReceipt,
    tier: PerfTier,
    nano_stats: &BTreeMap<String, ThroughputStats>,
    pg_stats: Option<&BTreeMap<String, ThroughputStats>>,
) {
    let rows = Some(tier.one_m_rows());
    let conc = tier.concurrency();
    let specs: [(&str, &str, Option<usize>); 15] = [
        ("copy_1m_rows_per_sec", "rows/s", Some(1)),
        ("point_pk_c1_qps", "qps", Some(1)),
        ("point_pk_c32_qps", "qps", Some(conc)),
        ("raw_2stmt_rc_c1_tps", "tps", Some(1)),
        ("tpcb_5stmt_c32_sync_off_tps", "tps", Some(conc)),
        ("tpcb_5stmt_c32_sync_on_tps", "tps", Some(conc)),
        ("m12_mixed_80_20_c32_ops", "ops/s", Some(conc)),
        ("m4_desc_secidx_limit20_qps", "qps", Some(1)),
        ("m5_range_topk_qps", "qps", Some(1)),
        ("smfi_high_card_hit_qps", "qps", Some(1)),
        ("smfi_high_card_miss_qps", "qps", Some(1)),
        ("smfi_low_card_null_range_qps", "qps", Some(1)),
        ("smfi_low_card_limit20_qps", "qps", Some(1)),
        ("smfi_low_card_count_star_qps", "qps", Some(1)),
        ("plpgsql_10k_loop_qps", "qps", Some(1)),
    ];
    for (name, unit, clients) in specs {
        if let Some(&n) = nano_stats.get(name) {
            let p = pg_stats.and_then(|m| m.get(name).copied());
            record_throughput(
                &mut receipt.metrics,
                &mut receipt.suites,
                &MetricSpec {
                    suite: "1m_row",
                    name,
                    unit,
                    clients,
                    rows,
                },
                n,
                p,
            );
        }
    }
}

fn print_summary(receipt: &GateReceipt, out_path: &Path) {
    println!("\n=== Track 8D PG-wire Performance Gate ===");
    println!(
        "suite={} tier={} pg_ref={} out={}",
        receipt.suite,
        receipt.tier,
        receipt.pg_ref_enabled,
        out_path.display()
    );
    println!(
        "{:<44} {:>14} {:>8} {:>14} {:>9}",
        "metric", "nano", "unit", "pg18.4", "speedup"
    );
    println!("{}", "-".repeat(94));
    for (key, m) in &receipt.metrics {
        let pg_str = m.pg_value.map_or_else(|| "-".to_string(), |v| format!("{v:.2}"));
        let sp_str = m.speedup.map_or_else(|| "-".to_string(), |s| format!("{s:.2}x"));
        println!("{key:<44} {:>14.2} {:>8} {pg_str:>14} {sp_str:>9}", m.value, m.unit);
    }
    println!("{}", "-".repeat(94));
}

#[test]
#[ignore = "Track 8D PG-wire performance gate; run via scripts/perf_gate.sh"]
fn pgwire_perf_gates() -> GateResult<()> {
    let suite = PerfSuite::from_env()?;
    let tier = PerfTier::from_env()?;
    let memory_only = std::env::var("HELIOS_PERF_MEMORY_ONLY")
        .is_ok_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"));
    let out_path = std::env::var("HELIOS_PERF_OUT")
        .map_or_else(|_| std::env::temp_dir().join("pgwire_receipt.json"), PathBuf::from);
    if let Some(parent) = out_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| format!("create output parent {}: {e}", parent.display()))?;
        }
    }

    let pg_ref_url = std::env::var("HELIOS_PG_REF_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let pg_guard = pg_ref_url.as_ref().map(|u| PgRefGuard::new(u.clone()));

    let server = GateServer::start(memory_only)?;
    let nano_connstr = server.connstr();

    let cli_workers = std::thread::available_parallelism().map_or(8, |n| n.get().clamp(4, 32));
    let cli_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cli_workers)
        .thread_name("pgwire-gate-cli")
        .enable_all()
        .build()
        .map_err(|e| format!("build client runtime: {e}"))?;

    let mut receipt = GateReceipt {
        schema_version: 1,
        protocol: "pgwire",
        suite: suite.as_str(),
        tier: tier.as_str(),
        timestamp_epoch_secs: SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs()),
        host: HostInfo {
            logical_cpus: std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get),
        },
        server_config: ServerInfo {
            max_connections: 128,
            memory_only: server.memory_only,
            durable_commit: false,
            statement_offload: heliosdb_nano::runtime_offload::statement_offload(),
        },
        pg_ref_enabled: pg_ref_url.is_some(),
        metrics: BTreeMap::new(),
        suites: BTreeMap::new(),
    };

    cli_rt.block_on(async {
        if suite.includes_pgbench() {
            let nano = run_pgbench_suite_for_target(&nano_connstr, "w8_pgb_", tier).await?;
            let pg = match pg_ref_url.as_deref() {
                Some(url) => Some(run_pgbench_suite_for_target(url, "w8_pg_ref_", tier).await?),
                None => None,
            };
            collect_pgbench_metrics(&mut receipt, tier, &nano, pg.as_ref());
        }

        if suite.includes_pg35() {
            let nano = run_pg35_suite_for_target(&nano_connstr, "pg35_", tier, false).await?;
            let pg = match pg_ref_url.as_deref() {
                Some(url) => Some(run_pg35_suite_for_target(url, "pg35_ref_", tier, true).await?),
                None => None,
            };
            collect_pg35_metrics(&mut receipt, tier, &nano, pg.as_ref());
        }

        if suite.includes_1m_row() {
            let nano = run_1m_row_suite_for_target(&nano_connstr, "w8_1m_", tier).await?;
            let pg = match pg_ref_url.as_deref() {
                Some(url) => Some(run_1m_row_suite_for_target(url, "w8_pg_ref_", tier).await?),
                None => None,
            };
            collect_1m_row_metrics(&mut receipt, tier, &nano, pg.as_ref());
        }

        Ok::<(), String>(())
    })?;

    drop(cli_rt);
    drop(server);
    if let Some(guard) = pg_guard {
        guard.cleanup_now();
    }

    let json = serde_json::to_string_pretty(&receipt).map_err(|e| format!("serialize receipt JSON: {e}"))?;
    std::fs::write(&out_path, format!("{json}\n")).map_err(|e| format!("write receipt {}: {e}", out_path.display()))?;

    print_summary(&receipt, &out_path);
    let compact = serde_json::to_string(&receipt).map_err(|e| format!("serialize compact receipt: {e}"))?;
    println!("PGWIRE_RECEIPT_JSON={compact}");

    Ok(())
}
