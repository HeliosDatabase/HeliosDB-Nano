**Unified live session views, cross-protocol backend signals, lock introspection, per-role limits, and audit verification**

Every PostgreSQL wire, MySQL wire, HTTP, MCP, admin-socket, and embedded session now registers in one live session registry exposed through `hdb_sessions`, `pg_stat_activity`, `information_schema.processlist`, and MySQL `SHOW [FULL] PROCESSLIST`, carrying the executing statement text, transaction state (`active`, `idle`, `idle in transaction`, `idle in transaction (aborted)`), `backend_start`, `xact_start`, `query_start`, `wait_event_type` / `wait_event`, client address and port, role, database, branch, and `application_name`. Disconnecting or closing a session removes it immediately.

`SELECT pg_cancel_backend(pid)` interrupts an executing statement (`57014`) without closing the connection, and `SELECT pg_terminate_backend(pid [, timeout])` aborts any open transaction, releases held locks, and closes the connection (`57P01`). MySQL `KILL QUERY <id>`, `KILL [CONNECTION] <id>`, and `POST /v1/queries/:id/cancel` share the same unified signal path and enforce role-ownership / superuser checks (`42501` / MySQL `1095`).

`pg_locks`, `hdb_locks`, and `pg_blocking_pids(pid)` expose live table locks, row locks, and advisory locks together with wait timestamps and blocking backend PIDs.

Per-role limits (`CREATE ROLE ... CONNECTION LIMIT n`, `ALTER ROLE ... CONNECTION LIMIT n`, and `ALTER ROLE <role> SET LIMITS (...)` / `RESET LIMITS` for `max_connections`, `max_concurrent_queries`, `statement_timeout`, `max_result_rows`, and `max_memory_bytes`) persist in the catalog and are enforced across PostgreSQL wire, MySQL wire, HTTP, MCP, and embedded sessions with `SQLSTATE 53400`.

The tamper-evident audit chain now covers MySQL wire logins, disconnects, account/grant statements, DDL, and `KILL` alongside PostgreSQL, HTTP, and MCP, honours `on_error = "refuse"` (`58030`), and can be verified online via superuser-only `SELECT * FROM hdb_audit_log` and `hdb_audit_verify()` or offline via `heliosdb-nano audit verify <path>`. The `[mcp]` TOML configuration section parses, validates, and wires inline and file-backed role tokens and governance caps into the MCP server.

Tests: `tests/sessions5_audit_and_locks.rs`, `tests/audit_chain.rs`, `tests/dict_views.rs`, `tests/db_scoped_locks_and_stats_i2.rs`, `tests/mysql_show_kill.rs`.
