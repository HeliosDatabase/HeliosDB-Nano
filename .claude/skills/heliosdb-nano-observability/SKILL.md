---
name: heliosdb-nano-observability
description: Tracing, slow-query logging, health checks, statistics, and metrics in HeliosDB-Nano. Covers `RUST_LOG` filters, the WARN-level slow-query log (1 s default threshold), the `GET /health` HTTP endpoint, REPL diagnostic commands (`\stats`, `\compression`, `\indexes`, `\timing`), and Prometheus integration where wired. Use this when the user is debugging performance, asking "why is this slow", monitoring uptime, or wiring Nano into Grafana / their alerting stack.
allowed-tools: Bash(heliosdb-nano *), Bash(curl *), Bash(psql *), Read
---

# Observability — Tracing, Metrics, Diagnostics

## When to use
- Debug a slow query.
- Wire Nano into a monitoring stack.
- Check the database is healthy from the outside.
- Get index / compression / vacuum recommendations.

## Verbs

| Verb | Surface | One-liner |
|------|---------|-----------|
| set log level | env | `RUST_LOG=info,heliosdb=debug heliosdb-nano start …` |
| trace one module | env | `RUST_LOG=heliosdb_nano::sql::planner=trace …` |
| /health | HTTP | `curl http://127.0.0.1:8080/health` |
| change health port | CLI | `--http-port 9090` |
| slow-query log | (auto) | logged at `WARN` for any statement > 1 s |
| stats (REPL) | REPL | `\stats` |
| compression stats | REPL | `\compression [<table>]` |
| index recommendations | REPL | `\indexes <table>` |
| query timing | REPL | `\timing` toggles, `\timing on` / `\timing off` set it |
| EXPLAIN | SQL | `EXPLAIN [ANALYZE] SELECT …` |

## Recipes

### Recipe 1: Verbose tracing for a single startup
```bash
RUST_LOG=info,heliosdb_nano=debug heliosdb-nano start --data-dir ./mydata
# In another terminal:
heliosdb-nano repl --data-dir ./mydata
heliosdb> SELECT * FROM users;          # tracing logs scroll in the server terminal
```

### Recipe 2: Filter to one module (rare deep-dive)
```bash
RUST_LOG=warn,heliosdb_nano::sql::planner=trace heliosdb-nano start …
```

### Recipe 3: HTTP health probe
```bash
heliosdb-nano start --data-dir ./mydata --http-port 8080 --daemon --pid-file h.pid &
curl -s http://127.0.0.1:8080/health
# {"status":"ok"}
```
Use this for k8s liveness/readiness probes, Fly.io health checks, etc.

### Recipe 4: Catch slow queries
The slow-query log fires at `WARN` for any single statement that exceeds 1 second. Run the server with `RUST_LOG=warn` (default) and they show up immediately:
```
WARN slow query (2.341 s): SELECT * FROM big_table WHERE …
```
Threshold is currently fixed at 1 s; treat anything that fires as a candidate for an index or query rewrite.

### Recipe 5: Index recommendations (REPL)
```
heliosdb> \indexes orders
   suggested:  CREATE INDEX idx_orders_customer ON orders (customer_id);
   reason:     12 SeqScans in last 1000 queries;
                         estimated cost saving: ~85 %.
```
Then implement (`CREATE INDEX …`) and re-`EXPLAIN` to confirm.

### Recipe 6: Stats / compression
```
heliosdb> \stats
   Tables: 12
   Branches:                  (the rows of pg_database_branches())
   Materialized view staleness: (the rows of pg_mv_staleness())
   Vector indexes:            (the rows of pg_vector_index_stats())

heliosdb> \compression orders
   compressed: 78.4 % of raw
   algorithm:  zstd (level 3)
```

### Recipe 7: EXPLAIN ANALYZE for one query
```sql
EXPLAIN ANALYZE
SELECT u.email, COUNT(p.id) FROM users u
  JOIN posts p ON p.author_id = u.id
 GROUP BY u.email
 ORDER BY 2 DESC LIMIT 10;
```
Read top to bottom: estimated rows vs. actual, time per node, cache-hit ratios.

### Recipe 8: Scrape `GET /metrics` with Prometheus
The HTTP listener serves `GET /metrics` (Prometheus text format) only with a monitoring key;
without one it answers 403 (fail closed):
```toml
[observability]
metrics_token_file = "/etc/helios/metrics.key"   # or metrics_token = "…"
metrics_allow_loopback = false                    # true: no key needed from 127.0.0.1 / ::1
```
The scraper sends `Authorization: Bearer <key>` (Prometheus `authorization: { credentials_file: … }`)
or `X-Monitoring-Key: <key>`. Families today: `heliosdb_build_info`, `heliosdb_uptime_seconds`,
`heliosdb_audit_enabled`, `heliosdb_audit_records_written_total`, `heliosdb_audit_write_failures_total`.

### Recipe 9: Audit log
With `[audit] enabled = true` the server appends a tamper-evident, hash-chained JSON-lines log
to `<data dir>/audit/audit-NNNNNNNN.log` (or `[audit] log_path`). Tail and verify with:
```bash
tail -f /var/lib/helios/audit/audit-*.log | jq -c '{time, role, class, statement, outcome}'
heliosdb-nano audit verify --data-dir /var/lib/helios
```
See `docs/guides/audit.md` for what is and is not recorded, the flush policy and `on_error`.

## Pitfalls
- **`RUST_LOG` is read once at startup**. Changing it after start has no effect — restart to apply.
- **Slow-query threshold is hardcoded at 1 s** today. Tracking issue if you need it configurable.
- **`/health` returns 200 even during catastrophic states** (e.g., disk full but the process is alive). It's a liveness probe, not a deep readiness probe — pair with a custom readiness check that runs `SELECT 1` against the data path.
- **`\stats` is a synchronous scan**: don't poll it on hot-path nodes more than every few minutes.
- **Tracing with `trace`-level on busy nodes** can produce hundreds of MB / minute. Always scope `RUST_LOG` tightly in production.

## See also
- `heliosdb-nano-server` — `--http-port` flag, audit configuration.
- `heliosdb-nano-query` — `EXPLAIN [ANALYZE]`, query patterns.
- `docs/TRACING_GUIDE.md` — deeper tracing/diagnostics walkthrough.
- `docs/guides/audit.md` — audit-log event taxonomy.
