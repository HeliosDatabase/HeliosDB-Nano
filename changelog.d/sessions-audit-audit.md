**Audit log: tamper-evident, hash-chained, and written by the server**

`[audit] enabled = true` (off by default) makes the server append a JSON-lines audit log whose records are linked by a SHA-256 hash chain, segmented with rotation by size and age and retention, continued across restarts. Recorded: logins, failed logins, disconnects and `SET ROLE`; every administrator-rule decision (before the statement runs); DDL and role/grant/policy statements; optionally writes and reads; filterable by class, role and table; literals can be redacted. `on_error = "refuse"` refuses administrator actions and DDL/role statements when the log cannot be written. `heliosdb-nano audit verify` reports the first broken link. Today the PostgreSQL wire records statements; the MySQL wire, HTTP API and MCP do not yet. README and docs/guides/audit.md now say "tamper-evident" and describe exactly this.

**`GET /metrics`**

The HTTP listener serves Prometheus metrics only with a monitoring key (`[observability] metrics_token` / `metrics_token_file`, or loopback when `metrics_allow_loopback = true`); otherwise 403.

Tests: tests/audit_chain.rs, unit tests in src/audit/sink.rs and src/api/metrics.rs
