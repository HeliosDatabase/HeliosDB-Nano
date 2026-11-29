# Audit log

A server started with `[audit] enabled = true` appends a **tamper-evident** audit log: JSON
lines in segment files, each record linked to the one before it by a SHA-256 hash chain.
Editing, deleting or reordering a record breaks the chain, and `heliosdb-nano audit verify`
reports the first broken link. The log is tamper-*evident*, not tamper-*proof*: someone who can
write the files can rewrite the whole chain from a point onwards, and removing records from the
end of the newest segment cannot be detected (there is no external anchoring of the chain).

## Configuration

```toml
[audit]
enabled = true                 # default false: nothing is written
log_path = "/var/log/helios/audit"   # default <data dir>/audit
events = ["connection", "ddl", "role", "admin"]   # default; add "write", "read"; [] = all
roles = []                     # only these roles ([] = every role)
tables = []                    # write/read records: only statements naming these tables ([] = all)
on_error = "refuse"            # or "continue"
redact_literals = false        # replace string and numeric literals with ?
max_segment_bytes = 67108864   # rotate at 64 MiB
max_segment_age_secs = 0       # rotate by age (0 = never)
max_segments = 0               # keep at most N segments (0 = keep all)
```

A server whose log cannot be opened does not start. A server in memory (`--memory`) needs
`log_path`.

## What is recorded

| class        | events |
|--------------|--------|
| `connection` | login (listener and authentication method), failed login (reason and SQLSTATE), disconnect, `SET ROLE` / `SET SESSION AUTHORIZATION` |
| `admin`      | every decision of the administrator rule (granted, or refused with 42501), before the statement runs |
| `ddl`        | `CREATE` / `ALTER` / `DROP` / `TRUNCATE` / `COMMENT` / `REINDEX` |
| `role`       | `CREATE/ALTER/DROP ROLE/USER/POLICY`, `GRANT`, `REVOKE`, `ALTER DEFAULT PRIVILEGES`, `REASSIGN OWNED`, `DROP OWNED` |
| `write`      | `INSERT` / `UPDATE` / `DELETE` / `MERGE` / `COPY`, and `CALL` / `DO` / SQL `EXECUTE` (what they run is not seen) |
| `read`       | `SELECT` / `WITH` / `VALUES` / `TABLE` / `SHOW` / `EXPLAIN` |

Each record holds `seq`, `time` (UTC, microseconds), `node`, `session` (the backend pid),
`role`, `class`, `statement` (as written, or redacted), `objects` (table names it mentions),
`outcome` (`ok` or the SQLSTATE of the failure), `rows`, `prev` and `hash`.

Routes recorded today: the PostgreSQL wire (TCP, TLS, Unix socket, admin socket), simple and
extended protocol (an extended statement is recorded with its `$n` placeholders; parameter
values are not recorded). Administrator decisions are recorded on every route. Not yet
recorded: statements of the MySQL wire, the HTTP API and MCP; client address, database, branch
and rows affected are not filled in yet.

## Flush policy and failures

* `admin` records are written and fsynced before the statement runs.
* For `ddl` and `role` statements the log is checked writable (fsync) before the statement
  runs; their record is written and fsynced when the statement has answered, before the session
  reads its next statement.
* `connection`, `write` and `read` records are written to the operating system and reach the
  disk with the next synchronous record or segment rotation.
* `on_error = "refuse"`: an `admin` decision or a `ddl`/`role` statement whose log cannot be
  written is refused. A record that fails after its statement already answered is logged and
  counted (`heliosdb_audit_write_failures_total` on `/metrics`). `on_error = "continue"`: every
  failure is counted and the statement proceeds.

## Segments, restarts, rotation

Segments are `audit-00000001.log`, `audit-00000002.log`, …. The chain continues across segments
and across restarts: at start the last hash is recovered from the newest segment. A segment
rotates at `max_segment_bytes` or `max_segment_age_secs`; with `max_segments` the oldest
segments are deleted and the oldest kept record becomes the start of the verified chain.

A write that a crash or a full disk cut short leaves a last line without its newline. Nothing
is appended after such a line: the next record starts a new segment and links to the last
complete record, and `audit verify` passes over the fragment (a complete record cut down to a
fragment is still detected: the record after it no longer links).

## Verifying

```bash
heliosdb-nano audit verify --data-dir /var/lib/helios       # or --dir <log dir>, or --config <file>
heliosdb-nano audit verify --dir /var/log/helios/audit --from 1000 --to 2000 --json
```

Exit status 0 when the chain verifies, 2 with the segment and line of the first broken link
(content changed, a record deleted or replaced, a sequence gap, an unparseable line that is not
the cut-short end of a segment), 1 on an
error. `--from`/`--to` are sequence numbers; the chain is always walked from its start.

## Shipping

The files are plain JSON lines: any collector that tails files can ship them. Ship closed
segments and keep a copy outside the server's reach if the log must survive a compromised host.

## The in-database `AuditLogger`

`heliosdb_nano::audit::AuditLogger` (per-event checksums, `__audit_log` table) is a library API
an embedding application may call itself. The server does not use it.
