---
name: heliosdb-nano-server
description: Run HeliosDB-Nano as a server (daemon mode) with TLS, authentication, HA replication, and user management. Covers `heliosdb-nano start | stop | status`, TOML configuration sections, the four authentication modes (trust / password / md5 / scram-sha-256), TLS cert/key wiring, the three HA replication roles (standalone / primary / physical standby, one replication port), the three sync modes (async / semi-sync / sync), and per-user account creation. Use this when the user wants a long-running database process, multi-client access over the network, or any HA setup.
allowed-tools: Bash(heliosdb-nano *), Bash(psql *), Bash(systemctl *), Read
---

# Server Operations (Daemon Mode, TLS, Auth, HA, Users)

## When to use
- Multiple processes / hosts need to share one Nano database.
- You need encryption-in-transit (TLS).
- You need password / md5 / SCRAM-SHA-256 authentication.
- You need a physical standby (`ha-tier1`). Active-active and sharding do not exist.

> **Risk note**: this skill is production-affecting. Confirm with the user before running `start --daemon`, `stop`, force-kill, or HA reconfiguration in production.

## Verbs

| Verb | Surface | One-liner |
|------|---------|-----------|
| start (foreground) | CLI | `heliosdb-nano start --data-dir ./mydata` |
| start (daemon) | CLI | `heliosdb-nano start --data-dir ./mydata --daemon --pid-file ./heliosdb.pid` |
| stop | CLI | `heliosdb-nano stop --pid-file ./heliosdb.pid [--data-dir DIR] [--timeout 330] [--no-wait] [--force] [--json]` (waits for the shutdown; signals only a verified server; exit 0 stopped, 1 failed or still shutting down, 3 not running, 4 stale PID file; a container needs a stop grace period above 300 s) |
| status | CLI | `heliosdb-nano status --pid-file ./heliosdb.pid [--data-dir DIR] [--json]` (exit 0 running, 3 not running, 4 stale PID file); a running server is asked through its admin socket (version, role, state, ready, epoch, standby lag, connections) and the report says `Source:` server or files |
| admin socket | CLI | `<data-dir>/.s.hdb.admin` (mode 0600; `--admin-socket <path>\|off`): the server's own OS user logs in as `postgres` without a password; server control (`SWITCHOVER`, `pg_promote()`, `SET NODE ALIAS`) needs a session on it or TLS + password as a superuser role, 42501 otherwise |
| check a config file | CLI | `heliosdb-nano config check --config nano.toml [--strict] [--json]` (exit 0 clean, 1 does not load or validate, 2 warnings under `--strict`; secrets redacted; `start --strict-config` refuses the same warnings) |
| TLS | CLI | `--tls-cert ./certs/srv.crt --tls-key ./certs/srv.key` |
| auth | CLI | `--auth scram-sha-256 --password 'admin-secret'` |
| HA primary | CLI | `--replication-role primary --replication-port 5433 --replication-token-file ./replication.token --sync-mode semi-sync` |
| HA standby | CLI | `--replication-role standby --primary-host 127.0.0.1:5433 --replication-token-file ./replication.token` (`--primary-host` = the primary's replication port) |
| HA readiness | HTTP / SQL | `curl :8081/ready` (200 ready, 503 not) · `SELECT heliosdb_require_ready()` · primary's `/health` lists `standbys` |
| archived WAL | CLI / SQL | `heliosdb-nano archive list\|verify [--deep]\|gaps\|prune [--dry-run] --data-dir ./mydata` · `SELECT * FROM heliosdb_recovery_window` (also `heliosdb_archived_wal`, `heliosdb_archive_gaps`) · `/health` → `"archive":{…}` |
| recover a standby from segments | CLI | `heliosdb-nano recover --data-dir ./standby --from-archive /srv/segments [--through SEQ] [--then primary --primary-host H:5433 -- <start args>]` (stopped standby; exit 2 = archive gap, range printed) |
| recover a standby from the primary | CLI | `heliosdb-nano recover --data-dir ./standby --from-primary --primary-host H:5433 --replication-token-file ./replication.token [--full\|--no-full-copy] [--full-copy-threshold 50] [--leaf-bytes 4MiB] [--replace] [--stage-dir DIR] [--then primary\|stop]` (stopped standby: nothing / incremental fast-forward / full copy; exit 3 = full copy needed, not applied; `--then primary`, the default with --primary-host, runs the node in this process and hands on the token, limits and TLS flags given here: use `--then stop` under a service manager) |
| promote a RUNNING standby (switchover / failover) | SQL | `SELECT pg_promote(true, 60)` on the standby, in an administrator's session (its admin socket, or TLS + password as a superuser role; 42501 otherwise) (`t` once it serves as the primary, `f` when the seconds ran out and it goes on; `pg_promote(false, 60)` answers `t` at once) — fences the primary through its replication session, epoch + 1, same history, every session ended with FATAL 57P01; `[replication] promote_without_fence = "allow"\|"refuse"`, `promote_fence_timeout = "10s"` |
| promote a STOPPED standby (switchover / failover) | CLI | `heliosdb-nano promote --data-dir ./standby [--primary-host H:5433 --replication-token-file ./replication.token] [--fence-timeout 30] [--force] [--no-fence] [--then start\|stop]` (stopped standby; proves the tail, fences the old primary, tails it, epoch + 1, same history; exit 2 = refused) · `heliosdb-nano status --data-dir DIR` (role, epoch, fence) |
| rewind a former primary into a standby | CLI | `heliosdb-nano recover --data-dir ./old-primary --from-primary --primary-host NEW:5433 --replication-token-file ./replication.token [--full --replace]` (stopped, fenced or superseded primary of the same history; rewound IN PLACE by fast-forward — only what diverged travels; refused: another history, a source at its own or a lower epoch) |
| SWITCHOVER (both roles, one command) | SQL | on the PRIMARY, in an administrator's session (its admin socket, or TLS + password as a superuser role): `SWITCHOVER CHECK TO '<standby>'` (rows `check`, `ok`, `detail`; nothing changes) · `SWITCHOVER TO '<standby>'` (node id, replication address or alias from `/health` `standbys`): the standby promotes online (fencing this primary), this primary demotes in-process and follows it; one row `new_primary`, `epoch`, `final_sequence`, `this_node`, `other_standbys`, then FATAL 57P01; administrator's session only (42501); roles recorded in `<data dir>.role.toml`, bound to the directory |
| archive-only standby | CLI | `--replication-role standby --source archive --archive-source /srv/segments` (no replication connection, no token needed) |
| cascading standby | TOML | `[replication.physical] cascade = true` on a standby + its own `--replication-port`; downstream `--primary-host` = that port |
| MySQL listener | CLI | `--mysql --mysql-listen 127.0.0.1:3306` (asks for the same accounts and passwords as the PostgreSQL wire unless `--auth trust`; plugin `caching_sha2_password`; TLS with `--mysql-tls-cert`/`--mysql-tls-key`; `--mysql-rsa-private-key <pkcs8.pem>` keeps one RSA key for password logins over plain TCP) |
| Unix socket (PG) | CLI | `--pg-socket-dir /tmp` (mode 0770; `--pg-socket-mode 0777` for every local user) |
| Unix socket (MySQL) | CLI | `--mysql-socket /tmp/heliosdb-mysql.sock` (authenticates like the TCP listener; mode 0770; `--mysql-socket-mode 0777` for every local user) |
| HTTP health port | CLI | `--http-port 8080` |
| TOML config | CLI | `--config ./config.toml` |
| roles (catalog records, not logins) | REPL | `\user list`, `\user add <n>`, `\user remove <n>` run `CREATE ROLE` / `DROP ROLE`; `\password <n>` only says where server passwords come from |
| what the shell is connected to | REPL | `\conninfo` (the shell opens the database itself: no port, no TLS) |
| reload shell settings | REPL | `\config reload` (the shell was started with `--config <file>`) |

## TOML configuration sections

`config.example.toml` (in repo root) is the template. Key sections used in this skill:

```toml
[server]                     # --listen / --port win over these two keys
listen_addr     = "127.0.0.1"
port            = 5432
max_connections = 200

[storage]
path                  = "./mydata"
memory_only           = false
wal_enabled           = true
compression           = "zstd"

[encryption]
enabled = false              # key source and algorithm: see config.example.toml

[session]
timeout_secs            = 3600
max_sessions_per_user   = 50

[locks]
timeout_ms                 = 5000

[audit]
enabled    = true

[replication]                # HA replication (docs/guides/physical-standby.md)
role                = "primary"   # standalone | primary | standby
replication_port    = 5433        # THE replication port (NPHYS004); loopback unless tls_enabled
token_file          = "/etc/heliosdb/replication.token"
sync_mode           = "async"     # async | semi-sync | sync (primary: what a commit waits for)
min_acks            = 1           # standbys that must acknowledge (1..=64)
sync_timeout_ms     = 10000
sync_timeout_action = "warn"      # warn | fail
# tls_enabled      = true         # primary: TLS on the replication port (binds --listen's address)
# tls_cert_path    = "/etc/heliosdb/repl.crt"   # else the [server]/--tls-cert pair
# tls_key_path     = "/etc/heliosdb/repl.key"
# tls_ca_path      = "/etc/heliosdb/standby-ca.crt"   # mutual TLS: standbys present a client cert
# snapshot_export_lease_secs = 3600   # an interrupted bootstrap copy resumes within this
# standby only:
# primary_host     = "127.0.0.1:5433"
# primary_tls_ca_path = "/etc/heliosdb/repl-ca.crt"   # TLS is the default for a non-loopback primary
# max_standby_lag  = "30s"
# on_unrecoverable = "stay-up"    # stay-up | exit
# source           = "primary"    # primary | archive (spec P3.2: archive-only standby, --source)
# archive_source   = ["/srv/segments"]   # --archive-source DIR (repeatable), with source = "archive"

# [replication.physical]
# cascade = true                  # STANDBY: serve downstream standbys on its replication_port (P3.2)

[replication.archive]        # archived WAL + recovery window (both roles; spec P3.1)
# enabled             = true            # --archive=false
# dir                 = "/srv/nano/primary.archive"   # default <data dir>.archive; never inside the data dir
# segment_max_bytes   = "64MiB"         # --archive-segment-max-bytes
# segment_max_secs    = 300
# fsync_bytes         = "8MiB"
# recovery_window     = "7d"            # --archive-recovery-window
# max_bytes           = "unlimited"     # pruning inside the window SHORTENS it (WARN), never stalls writes
# disk_reserve        = "10%"           # or a size, e.g. "20GiB"
# prune_interval_secs = 60
```

## Long statements do not stall the server

Since 4.42.0 a statement that runs for a long time (a big `INSERT … SELECT`, a full
scan, an aggregate) no longer stops the server from accepting connections, serving other
sessions, answering `/health` or feeding its physical standbys. The server runs each
executed statement with `tokio::task::block_in_place`, which hands its async worker to
another thread for the statement's duration. Primary-key point reads, result-cache hits
and autocommit primary-key `UPDATE` / `DELETE` statements of one row (simple and
prepared) stay on the worker; every other executed statement pays one handoff, roughly
10 µs. A primary-key write that has to wait — for a lock, a synchronous standby, an fsync
or a RocksDB stall — leaves the worker for the wait, and one inside a transaction, or
beside another session's open transaction, takes the handoff.

`HELIOSDB_NANO_STATEMENT_OFFLOAD=off` (also `0`, `false`, `no`, `disabled`) turns the
handoff off for throughput A/B runs on hosts whose workload has only short statements;
the server logs a warning, and a long statement then blocks its worker and the I/O it
was driving, as in 4.41. Embedded users are unaffected: the library never hands off
unless the embedder calls `heliosdb_nano::runtime_offload::set_statement_offload(true)`.

## Recipes

### Recipe 1: Foreground server, trust auth (development)
```bash
heliosdb-nano start --data-dir ./mydata --port 5432 --listen 127.0.0.1
# Logs stream to stdout. Ctrl-C stops.
```

### Recipe 2: Daemon mode with PID file
```bash
heliosdb-nano start \
    --data-dir ./mydata \
    --daemon \
    --pid-file /var/run/heliosdb.pid

heliosdb-nano status --pid-file /var/run/heliosdb.pid
heliosdb-nano stop   --pid-file /var/run/heliosdb.pid
```

### Recipe 3: TLS + SCRAM-SHA-256 (production-ish)
```bash
heliosdb-nano start \
    --data-dir ./mydata \
    --tls-cert ./certs/server.crt \
    --tls-key  ./certs/server.key \
    --auth scram-sha-256 \
    --password 'admin-strong-secret' \
    --daemon --pid-file ./heliosdb.pid
```
Client:
```bash
PGSSLMODE=require psql -h db.example.com -p 5432 -U heliosdb
```

### Recipe 4: HA Tier-1 — primary + physical standby
A standby is a read-only **physical replica**: it applies the primary's RocksDB write groups over ONE replication connection to the primary's `--replication-port`. Full guide: `docs/guides/physical-standby.md`. On one host the connection is plaintext on loopback (below); a standby on **another host** uses TLS (Recipe 4b). An interrupted bootstrap copy resumes where it stopped (the primary leases the snapshot for `snapshot_export_lease_secs`, default 1 h).
```bash
install -d -m 700 /srv/nano                       # owner-only parent of both data dirs
head -c 32 /dev/urandom > /srv/nano/replication.token && chmod 600 /srv/nano/replication.token
```
**Primary:**
```bash
heliosdb-nano start \
    --data-dir /srv/nano/primary --port 5432 --http-port 8080 \
    --replication-role primary \
    --replication-port 5433 \
    --replication-token-file /srv/nano/replication.token \
    --sync-mode semi-sync \
    --daemon --pid-file /srv/nano/primary.pid
```
**Standby** (absent or empty data dir → bootstraps a verified copy, then follows; restart → resumes at its cursor):
```bash
heliosdb-nano start \
    --data-dir /srv/nano/standby --port 5442 --http-port 8081 \
    --replication-role standby \
    --primary-host 127.0.0.1:5433 \
    --replication-token-file /srv/nano/replication.token \
    --daemon --pid-file /srv/nano/standby.pid
```
Verify:
```bash
curl -s http://127.0.0.1:8081/ready      # 200 when streaming; body = state, cursor, lag
curl -s http://127.0.0.1:8080/health     # primary: "standbys":[{…,"applied":"0/1F4",…}]
psql -h 127.0.0.1 -p 5442 -c "SELECT heliosdb_require_ready(), pg_is_in_recovery()"
```
Sync tuning lives in `[replication]`: `min_acks`, `sync_timeout_ms`, `sync_timeout_action = "warn" | "fail"` (`fail` errors a commit that IS durable on the primary — never blind-retry it).
**Promotion is explicit, asked of the standby** (Recipe 4f): `SELECT pg_promote(true, N)` on a RUNNING standby, `heliosdb-nano promote` on a STOPPED one; `SWITCHOVER TO '<standby>'` on the primary asks it of the standby and demotes the primary into its standby (Recipe 4g); Nano never fails over by itself (an operator, or HeliosDB Proxy's `[auto_promote] method = "pg_promote"`, asks), and a standby's data directory cannot otherwise be reopened as a primary. A standby in `needs_recovery` (history mismatch, pruned WAL, wrong token, protocol version) stays up refusing data reads with SQLSTATE 55000. A pruned WAL is first filled from the primary's WAL archive automatically (Recipe 4d); only a gap neither holds is refused (the reason names the range and both floors). Recover it from copied segments (`heliosdb-nano recover --from-archive`, Recipe 4d), or from the primary (`heliosdb-nano recover --from-primary`, Recipe 4e: ships only the key ranges that differ, or a full copy swapped in with `--replace`). A TLS failure (wrong CA, bad certificate) is NOT `needs_recovery`: the standby keeps reconnecting with `"reason": "tls: …"` on `/health`. Loopback test pair: `scripts/regress/nano-physical-pair.sh --binary <path> --start` (add `--tls` for a TLS pair).

### Recipe 4b: Remote standby over TLS
```bash
# Primary (10.0.0.5): --replication-tls binds the replication port on --listen's address.
heliosdb-nano start --data-dir /srv/nano/primary --listen 10.0.0.5 --port 5432 \
    --replication-role primary --replication-port 5433 \
    --replication-token-file /srv/nano/replication.token \
    --replication-tls --replication-tls-cert /etc/heliosdb/repl.crt --replication-tls-key /etc/heliosdb/repl.key
#   add --replication-tls-ca /etc/heliosdb/standby-ca.crt for mutual TLS
# Standby (another host): TLS is the default for a non-loopback --primary-host.
heliosdb-nano start --data-dir /srv/nano/standby --listen 10.0.0.6 --port 5432 \
    --replication-role standby --primary-host 10.0.0.5:5433 \
    --primary-ca /etc/heliosdb/repl-ca.crt \
    --replication-token-file /srv/nano/replication.token
#   mutual TLS: --primary-client-cert standby.crt --primary-client-key standby.key
curl -s http://127.0.0.1:8080/health | grep '"tls":true'
```
The token is still required over TLS. The certificate must name the `--primary-host` host (an IP is checked as an IP SAN; `--primary-server-name` overrides). Plaintext over a network needs `--allow-insecure-replication-remote` on both sides (dev only, INSECURE warning). A standby re-reads its CA/client cert at every reconnect; the primary loads its cert at start. Give a standby the primary's encryption key; there is no key rotation command, and rotation with standbys attached is unsupported until P5.

### Recipe 4c: Archived WAL and the recovery window
Every primary serving its replication port and every standby seals each write group it applies into `<data dir>.archive/<history>/<epoch>/<first>-<last>.hseg` (Oracle: archived redo logs; on by default). Segments are kept for `--archive-recovery-window` (default `7d`), bounded by `--archive-max-bytes` and `--archive-disk-reserve` (default `10%`). A full archive **never stalls the primary**: pruning inside the window shortens it, with one WARN (`recovery window shortened to …`) and `shortened = true`. Recovery FROM the archive: Recipe 4d.
```bash
psql -h 127.0.0.1 -p 5432 -c "SELECT configured_window_secs, effective_window_secs, segments, bytes_retained, shortened, state FROM heliosdb_recovery_window"
heliosdb-nano archive list   --data-dir /srv/nano/primary            # one line per segment (available / corrupt)
heliosdb-nano archive verify --data-dir /srv/nano/primary --deep     # re-hash + decode every frame; --key-file for an encrypted dataset
heliosdb-nano archive gaps   --data-dir /srv/nano/primary
heliosdb-nano archive prune  --data-dir /srv/nano/primary --dry-run  # a real prune is refused while the node runs
```
Each node needs its own archive directory (the archiver locks it). Moving a standby's data directory aside for a rebuild? Move its `<data dir>.archive` with it.

### Recipe 4d: Recovering a standby from archived WAL (spec P3.2)
- **Gap fill (automatic, Oracle FAL).** A standby away longer than the primary's RocksDB WAL retention is served the missing write groups from the primary's archive on its replication connection; the primary logs `serving a receiver … from the WAL archive`, its `/health` `standbys[]` entry shows `"source":"archive"`, then `"wal"`. Only a gap the archive cannot cover is refused `WalPruned` (range + both floors named).
- **`recover` (Oracle `RECOVER STANDBY DATABASE`).** On a STOPPED standby (a running one is refused, naming its pid), from segments copied into any directories (any node of the same history; copies dedupe by SHA-256). Every segment is verified deep BEFORE anything is applied; a corrupt or foreign one is named, exit 1, nothing applied. Exit 2 + `needs recovery: archive gap: sequences S..T` when the segments stop short. Re-run = no-op. An empty data dir is refused: a standby starts from a snapshot of the primary.
```bash
heliosdb-nano stop --pid-file /srv/nano/standby.pid
heliosdb-nano recover --data-dir /srv/nano/standby --from-archive /srv/copied-segments --config standby.toml
heliosdb-nano recover --data-dir /srv/nano/standby --from-archive /srv/copied-segments \
    --then primary --primary-host 127.0.0.1:5433 -- --port 5442 --replication-token-file /srv/nano/replication.token
```
- **Archive-only standby (managed recovery from archived logs).** `--source archive --archive-source DIR` (repeatable): no replication connection, posture `recovering` (mode `archive`, progress `"<cursor> of <newest>"`), ready while the segment holding its cursor is ≤ `max_standby_lag` old (else `catching_up`); a missing segment → `needs_recovery` naming the range, resumes when it appears. `heliosdb_standby_status.primary` = `archive:<dir>`. The data dir must already be an installed standby.
- **Cascading standby.** `[replication.physical] cascade = true` + `--replication-port 5443` on standby A; standby B uses `--primary-host 127.0.0.1:5443`. A strips its node-local records and serves the primary's groups/sequence numbers; A's `/health` has `"cascade":true` and lists B.

### Recipe 4e: Recovering a standby from the primary (spec P4.1)
Oracle `RECOVER STANDBY DATABASE FROM SERVICE`. On a STOPPED standby (a running one is refused, naming its pid), over the primary's replication port with the standby's token and TLS flags (as `resync`). The ladder:
1. **Nothing to copy** — the primary still serves the next write group (WAL or archive): `recover: the primary still serves sequence N…: nothing to copy`.
2. **Incremental fast-forward** — refused `WalPruned`/`Gap`: both sides digest the keyspace in `--leaf-bytes` leaves (default 4 MiB, SHA-256), only differing leaves travel as SST files (range-delete + ingest, 64 per batch), then the stage is re-cut at the primary's cut `T` (`start` resumes at `T`). Raw bytes: an encrypted dataset needs no key for this.
3. **Full copy** — another history/epoch (`HistoryMismatch`), `--full`, or differing bytes > `--full-copy-threshold` % (default 50) of the primary's: into an absent/empty dir directly; else into `<dir>.recover-full`, swapped in only with `--replace` (old dir kept as `<dir>.replaced-<UTC>`), otherwise exit 3 printing the two `mv`s (a re-run with `--replace` reuses the copy). `--no-full-copy` → exit 3 with the estimate.
```bash
heliosdb-nano stop --pid-file /srv/nano/standby.pid
heliosdb-nano recover --data-dir /srv/nano/standby --from-primary --primary-host 10.0.0.5:5433 \
    --replication-token-file /srv/nano/replication.token --primary-ca /etc/heliosdb/repl-ca.crt --then stop
heliosdb-nano recover --data-dir /srv/nano/standby --from-primary --primary-host 10.0.0.5:5433 \
    --replication-token-file /srv/nano/replication.token --replace   # allow a full copy to replace the dir
```
A fast-forward killed part-way leaves a record: `start` stays up in `needs_recovery` (`/ready` 503) with `fast-forward from the primary interrupted at sequence S→T: run heliosdb-nano recover --from-primary … to finish it`; re-run the same command (it continues the same cut while the primary's export lease holds). Stage dir `--stage-dir` (default `<dir>.recover-stage`, never inside the data dir) needs `2 × leaf × 64` free. Exit codes: 0 done · 1 refused/failed · 2 (`--from-archive` gap / usage) · 3 full copy needed, not applied. The standby's own archive lacks `S+1..T` afterwards; a downstream of a fast-forwarded cascading standby is recovered the same way against it.
Spec P5.1: a standby of a promoted primary's OLD epoch (`EpochStale`, same history) takes route 2 against the new primary; a superseded primary (`SourceStale`) is refused ("point --primary-host at the current primary"); a fenced primary's directory (`NANO-FENCED.json`) or a superseded primary's of the same history is REWOUND in place by fast-forward against the primary promoted over it (spec R3a: converted into a physical stage in one synced write, its primary-only files removed — history/fence records, `archive/`, `hnsw_snapshots/`, its own stale export checkpoints — then the differing leaves shipped; writes it committed after the promotion point are replaced, said at WARNING). A rewind killed part-way is finished by the same command (every `start` refuses the directory naming it). Refused, nothing changed: another history, a source at the directory's own epoch (`--full --replace` rebuilds it by a full copy instead) or a lower one. A divergence above `--full-copy-threshold` or a foreign file in the directory falls through to a full copy with `--replace` (exit 3 without it).

### Recipe 4f: Promoting a standby (spec P5.1, P5.2)
Oracle `SWITCHOVER` (graceful, the old primary reachable) / `FAILOVER TO` (the old primary lost); PostgreSQL `pg_promote()` and timelines.

**Online — a RUNNING standby** (what HeliosDB Proxy does: `SELECT pg_promote(true, N)`, then a fresh connection that must answer `pg_is_in_recovery() = f`):
```sql
SELECT pg_promote(true, 60);   -- on the standby, admin socket or TLS + password superuser: t once it serves as the primary (f if 60 s ran out; it goes on)
SELECT pg_promote(false, 60);  -- t at once, the promotion runs in the background
```
- **What happens, in order:** preflight (posture, configuration, TLS; the replication port it will serve is BOUND now — in use = refused, nothing changed) → `/health` `state = "promoting"` (`/ready` 503) → new connections get an empty placeholder (they answer `pg_is_in_recovery() = t`, `heliosdb_require_ready()` 55000 "promoting", data statements 55000) and every session of the store is ended with FATAL 57P01 (pushed, idle ones too; the caller after its answer) → the promotion waits up to N seconds until no session holds the store (a running statement is waited for and answered, never cut short; one that outlasts N ABORTS the promotion with the primary still unfenced) → the standby fences its primary THROUGH ITS OWN replication session (renewed under the promotion's identity, the tail proven by one poll, then `Fence`) and follows it to the fenced primary's final sequence → replication stops (the standby archive sealed) → the store is closed, converted exactly as `promote` converts, and reopened in-process as the primary of epoch + 1 (same history; its `--replication-port` serves standbys, archive `<H>/<E+1>/`). New connections see `in_hot_standby = off`, `timeline_id = E+1`.
- **Switchover vs failover:** with the primary reachable it is fenced and nothing is lost (switchover) — however slow it is: once it answers, or once the fence was sent, the promotion waits for `Fenced` at least 75 s whatever N (the caller gets `f`, the promotion goes on). With it UNREACHABLE (no live replication session for `promote_fence_timeout`, default `"10s"`), `[replication] promote_without_fence = "allow"` (default) promotes anyway with what the standby holds (failover: `repl:epoch` records `fenced = false`, WARNING logged; STONITH the old primary — or the first epoch-2 node that reaches it fences it); `"refuse"` answers 55000 naming `heliosdb-nano promote --force` and the standby keeps following. A primary that REFUSES the fence (another promotion fenced it) always aborts. After `Fenced` it never goes ahead unfenced: a fenced primary lost before the standby holds its final sequence aborts the promotion, naming both sequences — re-run `pg_promote` once it is back (same `Fenced`, the catch-up resumes) or `promote --force` to accept the loss.
- **Refusals (55000, nothing changed):** on a primary ("already the primary (epoch E)"), on a standby not `streaming`/`reconnecting`-within-lag (names its posture and `recover`), during another promotion ("in progress since"), on an archive-only standby (promote it offline), a replication port in use, plaintext where the pair replicates over TLS (set `[replication] tls_enabled` + `tls_cert_path`/`tls_key_path` on the standby: they are the keys it serves with once promoted). N outside 1..3600 → 22023. Through the embedded API → 55000 (the server session answers it).
- **Aborts** say whether the old primary is fenced (NOT / MAY be / IS at F) and name the next command; the standby is restored (its store served again, or its receiver and cascading port started again) and the caller gets 55000. **Failure after the record** (conversion/reopen), a panic included: the process exits 2 naming the command — `heliosdb-nano promote --data-dir D` finishes it (the record), then `start --replication-role primary`.
- **Rejoin the old primary** afterwards like any fenced one: `recover --from-primary --primary-host <new> --data-dir <old>` (rewound in place, Recipe 4e); its other standbys: `recover --from-primary --primary-host <new>` (fast-forward). Or do both roles at once from the primary: `SWITCHOVER TO` (Recipe 4g).

**Offline — a STOPPED standby**; the primary address, token and TLS default to the standby's config.
```bash
heliosdb-nano stop --pid-file /srv/nano/standby.pid
heliosdb-nano promote --data-dir /srv/nano/standby --config /srv/nano/standby.toml   # fences the old primary first
# promote: /srv/nano/standby is the primary of history <H> at epoch 2 (from 1; the old primary at 10.0.0.5:5433
#   was fenced at its sequence F and everything through F is here); start it with heliosdb-nano start --replication-role primary …
heliosdb-nano start --replication-role primary --data-dir /srv/nano/standby --replication-port 5433 …
heliosdb-nano promote --data-dir /srv/nano/standby --force       # old primary dead/isolated: promote anyway (a primary that answers is still fenced; writes past the standby lost)
heliosdb-nano promote --data-dir /tmp/clone-of-standby --no-fence # rehearsal on a CLONED dir: never contacts the primary
heliosdb-nano status --data-dir /srv/nano/old-primary             # role: fenced primary, epoch, fence
```
- **The fence** (sent only after a resume session proved the primary serves the standby's cursor): the old primary refuses every write from then on (25006 "write refused: this primary was fenced at …"), serves reads, `/ready` 503, `/health` `state = "fencing"` then `"fenced"`, `heliosdb_require_ready()` 55000, `SHOW transaction_read_only` = `on`, its pre-fence sessions end with FATAL 57P01 (pushed at the fence; one mid-statement at its next statement), its archive is sealed through the final sequence. `NANO-FENCED.json` makes every later open of the directory FENCED (restarted as a primary it serves reads only; as a standby `start` is refused, exit 2) — rejoin it: `recover --from-primary --primary-host <new> --data-dir <old>` (rewound in place). Unreachable without `--force` → exit 2 after `--fence-timeout` (30 s); a timeout AFTER the fence was sent says the primary may already be fenced — re-run `promote` (same `Fenced`). Already fenced by another promotion, or a primary at a newer epoch → exit 2 (a primary of that epoch exists: recover from it instead). An unfenced old primary fences itself when any epoch-2 node reaches it; STONITH is the operator's.
- **The epoch** (`repl:epoch`, `pg_control_checkpoint().timeline_id`, `/health` `epoch`) goes up by one; the history id is inherited (never a new one). The first open replays none of the old primary's logical WAL. Archives: `<archive>/<history>/<epoch>/`. Protocol `NPHYS004`: a resume carries its last write group, a mismatch is `Diverged` (recover with `--from-primary`); upgrade primary and standbys together.
- **Interrupted** (killed half-way): `NANO-PROMOTION.json` stays; every open of the dir (`start` any role, `recover`, `resync`, `repl`) is refused with `promotion interrupted: finish it with heliosdb-nano promote --data-dir D`; re-run `promote`. A running standby is refused (`stop it first`, or promote it online with `SELECT pg_promote(true, N)`). The same record, left by an online promotion that failed after it, is finished the same way.

### Recipe 4g: SWITCHOVER from the primary (spec R3b)
Oracle Data Guard `SWITCHOVER TO`; PostgreSQL has no single command (pg_promote + pg_rewind + restart).
```sql
-- on the PRIMARY's PostgreSQL port (simple query protocol; the embedded API refuses it)
SWITCHOVER CHECK TO '3f2a…';   -- every check, one row each: primary, demotable, rewind, target, streaming, online promotion, target preflight, follow, other standby(s)
SWITCHOVER TO '3f2a…';         -- new_primary | epoch | final_sequence | this_node | other_standbys; then FATAL 57P01
```
- **Order:** checks (a refusal is 55000, nothing changed) → the primary asks the standby over its live replication session (`PromoteRequest`, kind 30, capability `CAP_PROMOTE`; the standby answers `PromoteAnswer`, kind 31) → the standby runs its online promotion (as `pg_promote`, never unfenced) and fences this primary at epoch E+1 → this primary waits for the new primary to serve, then demotes in-process: sessions off the store (57P01, new connections get the placeholder: data statements 55000 "demoting"), replication source and archiver stopped, store released, rewound against the new primary (only what it wrote since the fence travels), reopened as its physical standby (`pg_is_in_recovery() = t`).
- **Requirements:** an administrator's session (the primary's admin socket `<data-dir>/.s.hdb.admin` as its own OS user, or TLS + password as `postgres`/`helios` or a `SUPERUSER` role; 42501 otherwise — plain TCP and `trust` sessions are refused whatever the role); a persistent store with a replication port; no MySQL listener, no `--dump-on-shutdown`; a directory the rewind can take (its census, read-only, in the preflight: no unknown directory, symlink, non-empty `lockfree_wal/`, or hard-link backup; a user's `heliosdb-nano.toml` / `server.key` are kept); the standby streaming within `max_standby_lag`; a TLS pair keeps TLS (the primary needs `--primary-tls --primary-ca` for the new primary's certificate). Other standbys of the old primary are named and are NOT re-pointed: `recover --from-primary --primary-host <new> --replace --then stop` each, then `start` it with `--replication-role standby --primary-host <new>`.
- **Roles across restarts:** `<data dir>.role.toml` (0600) beside each data dir (`[replication] role`, `primary_host`, the TLS a standby follows over; `[directory]` history, epoch, store IDENTITY); `start` applies it over the config file (WARN) — only to that directory (missing/empty/rebuilt → exit 2 naming the file) and never against the CLI (a contradicting `--replication-role` / `--primary-host` → exit 2 naming the file); restart with no role on the command line — a systemd `ExecStart` that passes `--replication-role` / `--primary-host` is refused after a switchover: move the role into the config file or drop those flags (the record supplies them; `--daemon` forwards what it resolved). The record sits beside the RESOLVED data path (symlinks followed). `promote`, `pg_promote`, `recover` rewrite one they find (`recover` also follows its recorded TLS); delete it to go back. A second `SWITCHOVER TO` from the new primary swaps back (epoch + 1 again).
- **Failures:** before the standby took the request — nothing changed; taken but its answer lost — never "nothing changed", the fence wait settles it; taken but no fence — still the primary; fenced but the new primary never serves, or demotion stopped before the directory changed (a rewind that stopped before converting reopens the store fenced) — stays the FENCED primary serving reads (full HTTP back), the error names `recover --from-primary … --replace --then stop` (finishes it whatever the plan picks: a full copy, chosen for a small or mostly-different store, is swapped in and the old dir moved to `D.replaced-<UTC>`, never deleted; `--then stop` so a copied command leaves no server in the operator's shell) then `start --replication-role standby --primary-host NEW` through the service manager; rewind failed after converting — the process exits 2, `start` refuses the dir naming the `recover` that finishes it. Every wait is bounded; the switchover runs on its own task (a cancelled caller abandons nothing); only ITS promotion's fence is accepted (the answer carries the promotion identity), and after a switchover that saw no fence the slot stays closed until a late fence can no longer come; SIGTERM during the demotion waits for it (≤ 300 s, else ERROR naming the `recover`, exit non-zero); printed `recover`/`start` commands carry the token and the pair's TLS flags.

### Recipe 5: Active-active replication — not available
HeliosDB Nano implements single-primary active-passive physical standby replication (`ha-tier1`, enabled by default), including online promotion, planned switchover, fencing/demotion, and online HA settings (see `docs/guides/ha-operations.md`). Multi-primary active-active replication is not supported.

### Recipe 6: Roles (REPL)
```
heliosdb> \user list                -- SELECT rolname, rolsuper, rolcanlogin FROM pg_roles
heliosdb> \user add reportreader    -- CREATE ROLE "reportreader"
heliosdb> \user remove olduser      -- DROP ROLE "olduser"
```
**A role made this way (or with `CREATE ROLE ... PASSWORD`) is a catalog record, not a login.** It
does not become a connectable account by being created. Its grants count, though: since 5.0 a
session whose login is a role in the catalog runs only what the role was granted (`GRANT` /
`REVOKE` are enforced on every route; `postgres`, a `SUPERUSER` role, the account given at start
and the embedded API are not restricted; see `docs/compatibility/privileges.md`).
`\password <name>` changes nothing: it prints where
the accounts a server accepts come from, which is the server's own authentication settings
(`heliosdb-nano start --auth ... --password ...` seeds the admin account; see Recipe 1).

`GRANT ... ON ALL TABLES IN SCHEMA` grants on the tables that exist at that moment; a table
created later needs its own grant (`ALTER DEFAULT PRIVILEGES` is refused with `0A000`).

### Recipe 7: systemd unit (template — not pre-baked)
```ini
# /etc/systemd/system/heliosdb-nano.service
[Unit]
Description=HeliosDB-Nano
After=network.target

[Service]
User=heliosdb
# Foreground unit: systemd supervises the server itself (no --daemon, no
# PIDFile). The password comes from a file, never from the command line.
ExecStart=/usr/local/bin/heliosdb-nano start \
    --data-dir /var/lib/heliosdb \
    --port 5432 \
    --listen 0.0.0.0 \
    --auth scram-sha-256 --password-file /etc/heliosdb/admin.password
# SIGTERM is the clean shutdown. A switchover demotion may take up to 300 s and
# a --dump-on-shutdown write as long as the data needs: do not let systemd's
# default 90 s stop timeout kill it.
KillSignal=SIGTERM
TimeoutStopSec=330
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

## Pitfalls
- **`--data-dir` and `--memory` are mutually exclusive**, but exactly one is required for `start`. Forgetting both is a startup error.
- **TLS requires *both* `--tls-cert` and `--tls-key`** — passing one without the other refuses to start.
- **`--auth password|md5|scram-sha-256` requires `--password`** for the seed admin account.
- **`--port` defaults to 5432**, which collides with PostgreSQL. On a host running both, set `--port 5433` (or stop PG).
- **Standbys never forward writes.** Writes, DDL and `nextval()` on a standby fail with SQLSTATE 25006; connect to the primary to write. A standby refuses `--mysql`/`--mysql-socket`, and its HTTP port serves only `/`, `/health`, `/ready`, `/version`.
- **`--primary-host` is the primary's replication port**, never its PostgreSQL or HTTP port (the standby says so if you get it wrong). Both nodes need the same 32-byte, mode-0600 `--replication-token-file`; a primary without one (or in memory) serves no replication port, and then no commit ever waits for a standby.
- **A 4.41.x logical standby directory is refused** ("rebuilt once: start with a new, empty data directory"). There is no in-place conversion.
- **Don't expose `0.0.0.0:5432` without TLS+auth**. Trust auth on a public bind is a wide-open database.
- **Daemon mode keeps a PID file**; if the file disappears (e.g., `/var/run` cleared on reboot) `stop` and `status` cannot find the process. Use `pkill -f heliosdb-nano` as a fallback and inspect the data dir for stale lock files.

## See also
- `heliosdb-nano-deploy` — Docker/compose, Fly.io, Railway, Render specifics.
- `heliosdb-nano-observability` — `/health`, slow-query log, `\stats`, tracing.
- `heliosdb-nano-backup` — combine `--dump-schedule` with daemon mode.
- `docs/guides/physical-standby.md` — physical standby: start, readiness, Proxy contract, sync modes, archived WAL and the recovery window, rebuild, limits.
- `docs/guides/ha_testing.md` — HA test suites and the pair fixture (the `tests/docker` lab is still out of service).
- `docs/guides/audit.md` — audit-log configuration.
- `config.example.toml` — full TOML config schema.
