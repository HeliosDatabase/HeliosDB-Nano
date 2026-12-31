# Physical standby

A HeliosDB-Nano standby is a **physical replica** of its primary: a read-only copy
of the primary's RocksDB keyspace, kept current by applying the primary's own
write groups, byte for byte. It serves read-only SQL on the PostgreSQL wire while
it applies, reports exactly how current it is, and stays up when its primary
cannot serve it.

This guide covers starting a pair, remote standbys over TLS, readiness, the
PostgreSQL-wire contract that HeliosDB Proxy relies on, the replication
connection, synchronous replication, the archived WAL and its recovery window,
rebuilding a standby (and resuming an interrupted copy), and the limits of this
release. The design is `docs/plans/PHYSICAL_STANDBY_REPLICATION.md`; the
one-connection protocol is spec P2.1
(`docs/plans/specs/P2_1_single_connection_control_plane.md`), TLS and the
resumable copy are spec P2.2 (`docs/plans/specs/P2_2_tls_remote_resumable.md`),
the archive is spec P3.1
(`docs/plans/specs/P3_1_archive_segments_recovery_window.md`).

## What a physical standby is

- **1:1 with the primary.** Every write on the primary is a RocksDB write group:
  one WAL record that holds the whole group, never split. The standby receives
  those records and applies each one verbatim, so its replicated keyspace at
  physical sequence `T` is identical to the primary's at `T`. Nothing is
  re-encoded: rows, catalog, counters, sequences, branches, vector index keys
  and encrypted values arrive exactly as the primary wrote them. That is why a
  physical standby has none of the coverage gaps of the former logical standby,
  which replayed a separate log of row changes.
- **Read-only.** The standby's storage engine opens in a mode whose write gate
  refuses every write the engine would otherwise make on its own (counter
  reseeds, snapshot registration, garbage collection, close-time flushes). The
  replication applier is the only writer. User writes, DDL and `nextval()` are
  refused with SQLSTATE `25006`. A write that reached the store some other way
  would poison it, and the standby would stop in `needs_recovery` rather than
  serve a copy that differs from the primary.
- **Current derived state.** The standby's applier takes one run (a poll, at
  most 32 MiB of write groups, or one larger group) under its lock at a time:
  it writes each group verbatim, then one publication brings the standby's
  in-memory structures (primary-key and unique indexes, vector indexes, the
  time-travel snapshot map, schema and plan caches) to the state after the
  run's last group, so `COUNT(*)`, index lookups, kNN searches and `AS OF`
  queries answer as the primary would at that sequence. Between two runs a
  reader sees exactly a state the primary itself could have crashed into
  (every applied group is complete); while a run is applied, the in-memory
  structures lag the store by at most that run, and the queries that would
  read them read the rows instead.
- **Snapshots that hold still.** A transaction on the standby reads the store as
  it was between two write groups: at its `BEGIN` under `REPEATABLE READ`, at the
  start of each statement under `READ COMMITTED`. Groups applied later do not
  change what it reads, whatever their commit timestamps, and neither does the
  primary's version garbage collection. The standby's store keeps the old rows
  until the transaction ends, so do not leave one open for long. A table that the
  primary renamed, gave a column of another type or, for a materialized view,
  refreshed since then is refused with SQLSTATE `0A000`: begin a new transaction.
- **Its own node state stays separate.** The standby keeps its cursor and
  posture in a node-local column family that is never part of the replicated
  keyspace.

## Vocabulary: Oracle terms in HeliosDB

Adapted from `docs/plans/STANDBY_RECOVERY_PLAN.md` §1 to what this release
ships. "P3", "P4" and "P5" are phases of the physical standby plan.

| Oracle | HeliosDB-Nano |
|---|---|
| Physical standby database | `--replication-role standby`: a physical replica of one primary |
| Active Data Guard (open read-only while applying redo) | Always: the standby serves read-only SQL while it applies. Its posture (below) says whether data reads are allowed |
| Standby `MOUNTED`, not open | No equivalent: a standby that may not serve data reads stays open and refuses them with SQLSTATE `55000` |
| SCN | The **physical sequence**: the RocksDB sequence number of the primary's writes. Shown as PostgreSQL LSN text, `HI/LO` hex (`hi = seq >> 32`, `lo = seq & 0xFFFFFFFF`) |
| Online redo | The RocksDB WAL (`*.log`) |
| Redo transport | The replication connection (`NPHYS004`) to the primary's `replication_port`, over TLS for a remote standby. The standby pulls write groups |
| Redo apply (MRP) | The physical applier: each write group is applied verbatim; a poll's groups (at most 32 MiB, or one larger group) are fsynced once and published together, then the standby's in-memory indexes are updated |
| Archived redo log | An **archived WAL segment**: `<archive>/<history>/<epoch>/<first>-<last>.hseg`, a sealed, checksummed file of whole write groups (see [Archived WAL and the recovery window](#archived-wal-and-the-recovery-window)). The primary's own RocksDB WAL retention (`[replication.physical] wal_retention_secs`, `wal_retention_size_mb`) only covers the archiver's lag and a reconnecting standby |
| `LOG_ARCHIVE_DEST_n` | `[replication.archive] dir` (`--archive-dir`, default `<data dir>.archive`). Every primary serving its replication port and every standby archives; `--archive=false` turns it off |
| RMAN catalog, `V$ARCHIVED_LOG` | The `heliosdb_archived_wal` view (and `heliosdb-nano archive list`): one row per segment file. No catalog database: the files describe themselves |
| `V$ARCHIVE_GAP` | The `heliosdb_archive_gaps` view, `heliosdb-nano archive gaps` |
| `RMAN> CROSSCHECK`, `VALIDATE ARCHIVELOG` | `heliosdb-nano archive verify` (header and footer), `archive verify --deep` (every byte and every frame) |
| `DELETE OBSOLETE` | The pruner of a running node; `heliosdb-nano archive prune` offline |
| FAL (gap fetch) | **Gap fill**: a standby whose next sequence the primary's RocksDB WAL no longer holds is served it from the primary's WAL archive, on the same replication connection, until the WAL holds the rest (see [Recovering from archived WAL](#recovering-from-archived-wal)). Only a gap the archive cannot cover either is refused (`WalPruned`, naming the range and both floors) |
| `RECOVERY WINDOW OF n DAYS` | `[replication.archive] recovery_window` (default `"7d"`); `heliosdb_recovery_window` shows the configured and the effective window |
| `DB_RECOVERY_FILE_DEST_SIZE` | `[replication.archive] max_bytes` (default `"unlimited"`) and `disk_reserve` (default `"10%"` of the filesystem). Unlike Oracle, a full archive never stops the primary: it shortens the window |
| `DUPLICATE … FOR STANDBY FROM ACTIVE DATABASE` | The **bootstrap copy**: a standby started on an empty directory downloads a verified checkpoint of the primary, then follows it. An interrupted copy resumes (like RMAN's restartable duplicate) |
| `RECOVER STANDBY DATABASE FROM SERVICE` | `heliosdb-nano recover --data-dir DIR --from-primary --primary-host HOST:PORT`: nothing when the primary still serves the standby's next write group, else an **incremental fast-forward** that ships only the key ranges that differ, else a full copy (see [Rebuilding from the primary](#rebuilding-from-the-primary-recover---from-primary)) |
| `RECOVER STANDBY DATABASE` (from archived logs) | `heliosdb-nano recover --data-dir DIR --from-archive SEGDIR…`: a stopped standby advanced from copied segments |
| Managed recovery from archived logs | `start --replication-role standby --source archive --archive-source DIR…`: an **archive-only standby**, no replication connection |
| Cascaded standby (a standby redo-transport source) | `[replication.physical] cascade = true` on a standby: it serves its own store on its `replication_port` to downstream standbys |
| Datafile block, block SCN | None: one key-value space with no per-key sequence. `recover --from-primary` compares key-range **leaves** (about 4 MiB of keys and values each) by SHA-256 digest |
| Block change tracking | None yet: the fast-forward's digest pass reads both datasets once, as RMAN does without a change-tracking file |
| `DBMS_COMPARISON.COMPARE` (a replica's content against its source) | `heliosdb-nano standby verify --data-dir DIR --against HOST:PORT`: the stopped standby brought to the primary's cut and compared with it leaf by leaf, nothing shipped (see [Verifying a standby](#verifying-a-standby-standby-verify)) |
| Incarnation, `RESETLOGS` | The dataset **history id** (`NANO-PRIMARY-HISTORY.json`, kept across promotions) plus the **epoch** (`repl:epoch` in the dataset, `pg_control_checkpoint().timeline_id`; 1 until the first promotion, one more per promotion) — see [Promotion and the epoch](#promotion-and-the-epoch) |
| Protection modes | `[replication] sync_mode`: `async` is Maximum Performance; `semi-sync` with `sync_timeout_action = "warn"` behaves like Maximum Availability. Maximum Protection has no equivalent (`fail` reports an error but never stops the primary) |
| `NET_TIMEOUT` | `[replication] sync_timeout_ms` |
| `SWITCHOVER TO` (graceful, both roles in one command) | `SWITCHOVER TO '<standby>'` on the PRIMARY, in an administrator's session (its admin socket, or TLS as a superuser role with a password): the standby is promoted online (it fences the primary first: nothing it committed is lost) and the old primary is demoted in-process into its standby — see [SWITCHOVER](#switchover-both-roles-in-one-command). Offline: `heliosdb-nano promote --data-dir DIR` on the stopped standby, then `recover --from-primary` on the old primary |
| `REINSTATE DATABASE` (flashback the old primary into a standby) | `heliosdb-nano recover --from-primary --data-dir OLD_PRIMARY --primary-host NEW_PRIMARY`: the old primary's directory is **rewound** in place by fast-forward — only what diverged after the promotion travels (see [Rewinding a former primary](#rewinding-a-former-primary)) |
| `FAILOVER TO` (old primary lost) | `heliosdb-nano promote --data-dir DIR --force`: promotes even when the old primary cannot be fenced (it is fenced all the same if it answers); writes it committed past the standby are lost |
| Fast-start failover, observer | None: promotion is the operator's (or the orchestration's) decision |
| `V$DATAGUARD_STATS`, `V$MANAGED_STANDBY` | `/health`, `/ready`, the `heliosdb_standby_status` view; on a primary, the `standbys` list of `/health` and the `pg_replication_standbys` view |

## Start a pair

Both nodes need the same replication token: one owner-only file of exactly 32
random bytes. The token bytes are never read from TOML or the environment, only
the file's path.

```bash
head -c 32 /dev/urandom > /etc/heliosdb/replication.token
chmod 600 /etc/heliosdb/replication.token
# The data directories' parent: owned by the user that runs Nano, owner-only.
install -d -m 700 /srv/nano
```

The primary serves its standbys on **one** port, its `--replication-port`
(default 5433). The standby's `--primary-host` names that port, never the
primary's PostgreSQL or HTTP port.

```bash
# Primary: PostgreSQL 5432, replication 5433, HTTP 8080
heliosdb-nano start --data-dir /srv/nano/primary --listen 127.0.0.1 --port 5432 \
  --replication-role primary --replication-port 5433 \
  --replication-token-file /etc/heliosdb/replication.token --http-port 8080

# Standby: PostgreSQL 5442, HTTP 8081, following the primary's replication port
heliosdb-nano start --data-dir /srv/nano/standby --listen 127.0.0.1 --port 5442 \
  --replication-role standby --primary-host 127.0.0.1:5433 \
  --replication-token-file /etc/heliosdb/replication.token --http-port 8081
```

The equivalent configuration (CLI flags override file values, which override
defaults; `config.example.toml` documents every key):

```toml
# primary
[replication]
role = "primary"
replication_port = 5433
token_file = "/etc/heliosdb/replication.token"
sync_mode = "async"          # async | semi-sync | sync

# standby
[replication]
role = "standby"
primary_host = "127.0.0.1:5433"
token_file = "/etc/heliosdb/replication.token"
max_standby_lag = "30s"
on_unrecoverable = "stay-up" # stay-up | exit
```

**The primary.** A persistent primary with a replication token serves its
replication port on its own; `--physical-replication=false` turns it off, and
with it every standby. An in-memory primary, or one without a token, serves no
replication port and says so once at startup. The port binds on `--listen`'s
address when that is a loopback address, or when it serves TLS
(`--replication-tls`, see "Remote standbys: TLS"); otherwise on `127.0.0.1`,
whatever `--listen` opens, and a log line says so: a plaintext token never
crosses the network unless `--allow-insecure-replication-remote` says it may.
The primary checkpoints into `[replication.physical] export_dir` to serve a
bootstrap copy; when none is set it is `<data dir>.physical-export` beside the
data directory (same filesystem, so a checkpoint is hard links), created mode
`0700`. `[replication.physical] max_sessions` (default 2) bounds concurrent
replication sessions, bootstrap copies included.

**The standby.** What it does depends on its data directory:

| Data directory | What the standby does |
|---|---|
| absent, or an existing empty directory | bootstraps: downloads a verified copy of the primary, renames it into place, then follows |
| an installed physical standby | resumes at its durable cursor; no second copy is made |
| a 4.41.x logical standby | refused (see "Converting a 4.41.x logical standby") |
| a primary's data directory | refused: a standby is never built over a primary's data |
| any other non-empty directory | refused, and left untouched |

A refused directory is never repaired, reset or deleted. The parent of the
standby's data directory must be owned by the user running Nano and not group-
or world-writable, because the copy is renamed into place there (so `/tmp`
itself will not do; use an owner-only directory inside it). The primary refuses
to serve from a group- or world-writable data directory for the same reason.
If the primary encrypts at rest, start the standby with the same dataset key:
it holds the primary's ciphertext unchanged (see "Encryption keys" under the
limits). A `--primary-host` on another host is reached over TLS (see "Remote
standbys: TLS"). `--replication-port` is unused on a standby. A standby started
before its primary is up and not ready, and bootstraps once the primary
appears.

**Ports.** Every node on one host needs its own PostgreSQL `--port`, HTTP
`--http-port` (`0` disables HTTP), and, on the primary, `--replication-port`.
A standby accepts no MySQL listener (`--mysql` and `--mysql-socket` are refused
before storage opens), and its HTTP listener mounts only `/`, `/health`,
`/ready` and `/version`.

## Remote standbys: TLS

A standby on another host reaches its primary's replication port over TLS. TLS
is the transport only: the replication token is still required, and checked,
in every mode, mutual TLS included. The protocol is unchanged (`NPHYS004`
inside the TLS stream; each side sets the `CAP_TLS` capability bit for its end
of the session).

```bash
# Primary on 10.0.0.5: the replication port binds 10.0.0.5:5433, over TLS.
heliosdb-nano start --data-dir /srv/nano/primary --listen 10.0.0.5 --port 5432 \
  --replication-role primary --replication-port 5433 \
  --replication-token-file /etc/heliosdb/replication.token \
  --replication-tls --replication-tls-cert /etc/heliosdb/repl.crt --replication-tls-key /etc/heliosdb/repl.key

# Standby on another host: TLS is the default for a non-loopback primary.
heliosdb-nano start --data-dir /srv/nano/standby --listen 10.0.0.6 --port 5432 \
  --replication-role standby --primary-host 10.0.0.5:5433 --primary-ca /etc/heliosdb/repl-ca.crt \
  --replication-token-file /etc/heliosdb/replication.token
```

Every key is a flat `[replication]` key with a CLI flag (the flag wins):

| `[replication]` key | Flag | Side | Meaning |
|---|---|---|---|
| `tls_enabled` | `--replication-tls` | primary | serve the replication port over TLS; it then binds on `--listen`'s address even when that is not loopback |
| `tls_cert_path`, `tls_key_path` | `--replication-tls-cert`, `--replication-tls-key` | primary | PEM certificate chain and key; when unset, the PostgreSQL pair (`--tls-cert` / `--tls-key`, or `[server] tls_cert_path` / `tls_key_path` with `[server] tls_enabled`); with neither the primary refuses to start, naming the keys |
| `tls_ca_path` | `--replication-tls-ca` | primary | mutual TLS: every standby must present a client certificate issued by this CA (and its token) |
| `tls_post_quantum` | `--replication-tls-post-quantum[=BOOL]` | primary | offer the X25519MLKEM768 hybrid key exchange; default: follows `--tls-post-quantum` |
| `primary_tls` | `--primary-tls[=BOOL]` | standby | connect over TLS; default **on when `--primary-host` resolves to a non-loopback address**, off on loopback |
| `primary_tls_ca_path` | `--primary-ca` | standby | the CA the primary's certificate must chain to; default: the system trust store (`SSL_CERT_FILE` or the distribution's CA bundle) |
| `primary_tls_server_name` | `--primary-server-name` | standby | the name the primary's certificate must carry; default: the host part of `--primary-host`. An IP literal is verified as an IP subject alternative name |
| `primary_tls_client_cert_path`, `primary_tls_client_key_path` | `--primary-client-cert`, `--primary-client-key` | standby | the client certificate for a mutual-TLS primary |
| `primary_tls_insecure_skip_verify` | `--primary-tls-insecure-skip-verify` | standby | accept any certificate (no chain or name check); only together with `allow_insecure_remote`, warned at start |
| `allow_insecure_remote` | `--allow-insecure-replication-remote` | both | plaintext over a non-loopback network, token included: isolated development only; an `INSECURE DEVELOPMENT OVERRIDE` warning is printed |
| `snapshot_export_lease_secs` | `--snapshot-export-lease-secs` | primary | how long a bootstrap copy's export outlives its session (see "Resuming an interrupted copy"); default 3600 |
| `snapshot_export_max_leases` | `--snapshot-export-max-leases` | primary | at most this many leased exports (1..=64, default 4; the oldest is dropped first) |

The rules:

- **The listener.** A plaintext replication port binds on loopback (on
  `--listen`'s address when that is loopback, else `127.0.0.1`). It binds on a
  non-loopback `--listen` address only with `--replication-tls`, or with
  `--allow-insecure-replication-remote`. Peers from any address are then
  accepted; each still authenticates with the token.
- **The standby.** A `--primary-host` that resolves to a non-loopback address
  is reached over TLS (the default there), or in plaintext only with
  `--allow-insecure-replication-remote`; `--primary-tls=false` without the
  opt-in is refused at start. Loopback stays plaintext unless `--primary-tls`
  asks for TLS.
- **Certificate failures are transport failures.** A wrong CA, an untrusted
  certificate, a name mismatch, or a mutual-TLS primary that refuses the
  standby's certificate leave the standby `connecting` / `reconnecting` (never
  `needs_recovery`: the data is fine, the network is not) with the reason on
  `/health` (`"reason": "tls: invalid peer certificate: UnknownIssuer"`), and
  it retries with the usual backoff. The primary logs every failed handshake
  with the peer and counts it; no `Refuse` frame can be sent before a
  handshake.
- **Rotation.** A standby reads its CA and client certificate again at every
  connection attempt: replace the files and the next reconnect uses them. A
  primary loads its certificate at start; restart it to rotate.
- **Reporting.** `/health`, `/ready` and `heliosdb_standby_status` carry
  `"tls": true|false` on both roles: on a standby, whether its current session
  is on TLS (both ends said so); on a primary, whether its replication port
  serves TLS.

The PostgreSQL wire is unaffected: PG-wire TLS (`--tls-cert`) stays optional and
independent, and carries no replication token.

## Readiness

A standby's **posture** says what it is doing. One snapshot of it feeds `/health`,
`/ready`, the `heliosdb_standby_status` view and the PostgreSQL-wire read guard,
so those surfaces can never disagree.

| Posture | Entered when | Data reads | `/ready` |
|---|---|---|---|
| `connecting` | no session has applied anything since the store was attached | refused, `55000` | 503 |
| `recovering` | a bootstrap copy is downloading (`progress`: bytes held / total) | refused, `55000` | 503 |
| `catching_up` | the first session has not yet reached its connect barrier (the primary's written sequence when the session began) | refused, `55000` | 503 |
| `streaming` | the session's cursor reached that barrier; kept while the session lives | served | 200 |
| `reconnecting` | a streaming session was lost; data is current as of the cursor | served for at most `max_standby_lag` after the loss, then refused | 200, then 503 |
| `needs_recovery` | a refusal the standby cannot resolve by itself (below); sticky until restart | refused, `55000` naming the reason | 503 |

- **`GET /ready`** answers 200 if and only if the node is ready (a primary is
  always ready), else 503. The body is the replication block below. `/ready` and
  `/health` stay public when the HTTP API requires credentials. A directory the
  standby never adopts is refused before the endpoint opens, so its first
  `/ready` already says `needs_recovery`. A refusal from the primary (a wrong
  token, another history, a WAL it no longer holds) arrives over the connection,
  so `/ready` first answers 503 with `connecting` or `catching_up`: poll for the
  state you expect instead of trusting the first 503.
- **`GET /health`** is liveness: always 200 while the process runs, with the
  replication block:

  ```json
  {"status":"ok","replication":{"role":"standby","state":"streaming","ready":true,
   "cursor":"0/1F4","primary_cursor":"0/1F4","lag_bytes":0,"lag_secs":0.4,
   "primary":"127.0.0.1:5433","sync_mode":"async","last_ack_sequence":500,"epoch":1,
   "tls":false,"reason":null,"progress":null}}
  ```

  The first eleven fields are frozen for HeliosDB Proxy (names and types).
  Spec P2.2 added three after them: `tls` (the replication session is on TLS),
  `reason` (why a standby is not streaming: the reason of a `needs_recovery`,
  or the last connection failure while `connecting` / `reconnecting`, such as
  `tls: invalid peer certificate: UnknownIssuer`; null otherwise) and
  `progress` (a `recovering` standby's download, `"<held>/<total> bytes"`). The
  `heliosdb_standby_status` view has the same three columns after the frozen
  ones.

  `cursor` is the sequence the standby has applied through and `primary_cursor`
  the primary's last reported barrier, both as LSN text. `lag_bytes` is their
  difference: write operations behind, not bytes. `lag_secs` is the time since
  the standby last confirmed it held everything its primary had. It is not the
  time since the last apply, which would grow forever on a current standby of
  an idle primary. `last_ack_sequence` is the durable sequence the standby last
  acknowledged to its primary. `epoch` is 1 until promotion arrives (P5). A
  primary reports the same block with `role = "primary"` and `ready = true`,
  plus its standbys (see "A primary's /health").
- **`[replication] max_standby_lag`** (default `"30s"`) is how long a standby
  that lost its primary still reports itself ready and serves data reads.
- **`[replication] on_unrecoverable`**: `"stay-up"` (default) keeps a refused
  standby up in `needs_recovery`, so a supervisor does not crash-loop it and
  status stays readable; `"exit"` exits instead, for supervisors that alert on
  exit.
- **`[replication] startup_timeout_secs`** (1..=3600, default 30;
  `--replication-startup-timeout-secs` overrides it) is how long a standby
  waits for it to stream before it starts serving anyway, not ready. Until then
  its PostgreSQL TCP port is bound and connections queue in its backlog,
  unanswered; its PostgreSQL Unix socket and a cascading standby's replication
  port are not open. Its HTTP endpoint does not wait: `/health` and `/ready`
  answer from the start (`/ready` 503 while it bootstraps or catches up), so
  `/ready` can say 200 a moment before PostgreSQL sessions are served. A daemon
  parent allows this budget plus its usual 5-second startup allowance.

## The PostgreSQL-wire contract (HeliosDB Proxy)

HeliosDB Proxy probes nodes over the PostgreSQL wire only; it never fetches
`/ready`. Each query below returns exactly one row with one column.

| Query | Primary | Standby |
|---|---|---|
| `SELECT heliosdb_require_ready()` | `t` | `t` when ready; otherwise ERROR, SQLSTATE `55000`, `standby is not ready: <state> (cursor X, primary Y)` plus the reason of a `needs_recovery` |
| `SELECT pg_is_in_recovery()` (also `::text`) | `f` | `t`, in every posture |
| `SELECT pg_current_wal_lsn()::text` | its written physical sequence, `HI/LO` hex | the same as the replay LSN |
| `SELECT pg_last_wal_replay_lsn()::text` | NULL | its applied physical sequence, `HI/LO` hex |
| `SELECT timeline_id::bigint FROM pg_control_checkpoint()` | the store's epoch (`1` before any promotion) | the epoch of the store it follows |
| `SELECT pg_promote(true, N)` | ERROR `55000`, "this node is already the primary (epoch E)" | `t` once it serves as the primary (`f` if `N` seconds ran out first; the promotion goes on), then the session is closed with FATAL `57P01` — see [Online](#online-select-pg_promotewait-wait_seconds) |

- ParameterStatus `in_hot_standby` is `on` on standby sessions and `off` on a
  primary. `server_version` is unchanged. A node whose role changes while a
  session is open — a standby promoted, a primary fenced — ends that session
  with FATAL `57P01` (pushed, also to idle sessions), so a client never keeps
  a role it read at startup.
- Because LSNs are physical sequences, Proxy's `lag_bytes` (primary LSN minus
  standby LSN) counts write operations behind. At a load of N writes per second,
  `max_lag_bytes = N * 30` allows about 30 seconds of lag. Nano's own
  `max_standby_lag` (seconds) is the readiness gate; the two are independent.
- Statement refusals are severity ERROR: `55000` for a data read on a standby
  that is not ready, `25006` for a write or `nextval()` on any standby. The
  readiness and status functions, `SET`, `SHOW`, `BEGIN`/`COMMIT`, `SELECT 1`
  and the system views answer in every posture.
- Logins are never refused for readiness, and the replication changes in this
  release do not touch this surface: as in P1, Proxy's health and topology
  logins (user `postgres`, application names `heliosdb-proxy-health` and
  `helios-topology`) are accepted in every posture, SSLRequest is always
  answered, and readiness is never a startup ErrorResponse. The node's
  authentication method applies as usual; PostgreSQL-wire TLS stays optional and
  carries no replication token.

## The replication connection

One port, one connection per standby, one protocol: `NPHYS004`. That connection
carries the bootstrap copy, the physical WAL, and the control plane (identity,
dataset history, epoch, heartbeats and acknowledgements). Until this release a
standby ran a second, native channel for its handshake and acknowledgements. Two
channels could disagree: a history mismatch only the native channel could see, a
refusal on the data channel that looked like a dropped socket and was retried
forever, and acknowledgements that named a logical position while the data moved
by physical sequence. On one connection every frame of a session is ordered and
names physical sequences only, and a primary that will not serve a standby says
why.

A frame is a 16-byte header, `MAGIC "NPHYS004" (8) | version u16 = 4 | kind u16 |
length u32`, big-endian, then a payload whose size every kind bounds before it is
allocated. A payload is read and written in steps of 1 MiB, each bounded by the
frame timeout: a large frame from a peer that keeps sending never times out, a
peer that stalls does. The session is request/response, driven by the standby
(R, the receiver) against the primary (S, the source):

| Frame | Direction | Payload |
|---|---|---|
| `Auth` | R to S | the 32-byte token, checked in constant time before anything else is read |
| `AuthOk` | S to R | none |
| `Hello` | R to S | node id; role `standby` or `resync`; history (none while bootstrapping); epoch; durable cursor (none for a fresh snapshot); capabilities (`CAP_TLS` when the standby's end is TLS); PostgreSQL port; sync mode |
| `HelloOk` | S to R | node id, history, epoch, barrier (the primary's written sequence), capabilities (`CAP_TLS` when the primary's end is TLS), replication endpoint, PostgreSQL port |
| `Refuse` | S to R | a code and a reason; the session ends |
| `Open` | R to S | `snapshot`, `snapshot of <id>` (a resumed download: the leased export it belongs to, else a fresh one), or `resume {history, after, last write group}` (the group's first sequence and SHA-256, spec P5.1: the primary verifies it is its own) |
| `Manifest` / `ResumeInfo` | S to R | the session the primary opened |
| `ChunkRequest` / `Chunk` | R to S / S to R | one bounded, digested piece of a checkpoint file |
| `PollRequest` | R to S | session, the sequence to continue after, a byte limit of at most 256 MiB (a coalescing target: the poll's first write group travels whatever its size, later ones only within the limit) |
| `PollStart`, `Batch`*, `PollEnd` | S to R | a contiguous interval of write groups, one `Batch` per write group, never split |
| `Heartbeat` | R to S | applied sequence, durable sequence, received-at time. This is **the acknowledgement**: one frame, two triggers (every 5 s when idle, and after a poll advanced the durable cursor, coalesced to at most one per 50 ms) |
| `HeartbeatAck` | S to R | the primary's barrier and clock |
| `Fence` | R to S | the epoch after the receiver's: `heliosdb-nano promote` fences this primary (spec P5.1), from a standby of this dataset that holds data |
| `Fenced` | S to R | the epoch it was fenced by and its final sequence: it refuses every write and everything before is durable |
| `Close` / `Closed` | R to S / S to R | orderly end |

Kind 13 of `NPHYS001` (`AuthRejected`) is retired: a wrong token is
`Refuse { AuthFailed }`. A peer that speaks `NPHYS001`, `NPHYS002` (a
pre-release build whose write groups were bounded at 64 MiB) or `NPHYS003` (whose resume
carries no last write group), is answered `Refuse { Version }` naming both versions, and a 4.41.x native peer is told to
upgrade. A standby pointed at a PostgreSQL or HTTP port gets an error saying
that `--primary-host` must name the primary's `--replication-port`.

**Refusals.** What the standby does with each code:

| Code | Sent when | The standby |
|---|---|---|
| `HistoryMismatch` | the primary is another dataset than the one the standby follows | `needs_recovery` |
| `Gap { expected, have_from, have_to }` | the primary cannot provide the next sequence contiguously | `needs_recovery` |
| `WalPruned { oldest }` | the WAL the standby needs is gone; `oldest` is the first sequence still retained | `needs_recovery` |
| `EpochStale { have, want }` | the primary is at a newer epoch than the standby (a standby was promoted): recover it from the new primary | `needs_recovery` |
| `Diverged { at }` | the standby's last write group, ending at `at`, is not the primary's (another primary of the same epoch numbered other writes alike) | `needs_recovery` |
| `Version` | another protocol version, or a request this source does not serve (a fence it cannot accept) | `needs_recovery` |
| `AuthFailed` | the token does not match | retried, 3 attempts in all (a token file being replaced on both nodes), then `needs_recovery` |
| `TooManySessions` | the primary already serves `max_sessions` sessions | `reconnecting`, with backoff |
| `SourceNotServing` | the primary is shutting down or failing on its side, or is fenced and bootstraps nobody (a snapshot or fast-forward of a superseded primary) | `reconnecting`, with backoff |
| `SourceStale { have, want }` | the source is a superseded primary (a lower epoch than the standby's); it fenced itself | `reconnecting`, with backoff, so a corrected `--primary-host` takes effect |
| (transport error) | connection refused, reset, timed out | `reconnecting`, with backoff |
| (TLS failure) | wrong CA, untrusted or misnamed certificate, refused client certificate | `reconnecting` (or `connecting` before the first session), reason `tls: …`, with backoff |

The reconnect backoff starts at 1 s and doubles up to 5 s. A standby in
`needs_recovery` stays up (unless `on_unrecoverable = "exit"`), refuses data
reads with `55000` naming the reason, and does not reconnect until it is
restarted. Reconnecting cannot help: the same primary would refuse it the same
way.

## Synchronous replication

`[replication] sync_mode` on the **primary** decides what a commit waits for. A
commit reads the primary's physical sequence right after its data write and
waits until `[replication] min_acks` standbys (default 1, range 1..=64)
acknowledge it:

| `sync_mode` | What a commit waits for | Comparable to |
|---|---|---|
| `async` (default) | nothing: it returns at once | Oracle Maximum Performance; PostgreSQL `synchronous_commit = local` |
| `semi-sync` | `min_acks` standbys of **this dataset** (same history) hold it durably (fsynced) | MySQL semi-synchronous replication; PostgreSQL `synchronous_commit = on` |
| `sync` | `min_acks` standbys have applied it (visible to their readers) | PostgreSQL `synchronous_commit = remote_apply` |

- **Who counts.** Only a serving standby that follows this primary (a resumed
  session) counts. A standby that is still downloading its bootstrap copy, and
  an offline `heliosdb-nano resync` receiver, never count. A primary that serves
  no replication port never waits, whatever `sync_mode` says, and warns at
  startup. With fewer serving standbys than `min_acks`, a commit times out:
  under `warn` only the first one (the primary then commits asynchronously
  until enough standbys acknowledge again), under `fail` every one.
- **Readable on return.** A standby applies and fsyncs a poll before it
  acknowledges it, so once a `semi-sync` or `sync` commit returns, the row is
  already readable on the acknowledging standbys.
- **Latency.** An idle standby polls every 100 ms, so a synchronous commit takes
  up to about the poll interval, plus the standby's apply and fsync, plus a round
  trip.
- **Timeout.** `[replication] sync_timeout_ms` (default 10000, range
  1..=86400000) bounds the wait. `[replication] sync_timeout_action` decides
  what happens next:
  - **`"warn"` (default).** The commit returns after the timeout, with a WARN:
    `synchronous replication not confirmed: N of M required standbys
    acknowledged physical sequence S within T ms ...`. The primary then commits
    asynchronously, without waiting, until `min_acks` standbys acknowledge the
    sequence that timed out, and then waits again (as MySQL semi-sync falls back
    to asynchronous). A primary whose standby is gone pays the timeout once, not
    on every commit.
  - **`"fail"`.** The PostgreSQL-wire client gets an ERROR, SQLSTATE `25000`,
    whose message contains `synchronous replication not confirmed` (and says the
    commit is durable on this primary but may not be on any standby), for a
    commit that **is durable on the primary**, like a cancelled synchronous
    commit in PostgreSQL. Do not blindly retry it: a retry writes it twice.
    Check whether the row exists first. `fail` never degrades to asynchronous: every commit
    waits the full timeout while too few standbys acknowledge. The error is
    reported on the PostgreSQL wire (simple and extended protocol); embedded
    API, MySQL-wire and REST writes only log it, and their commit stands.
- During shutdown, waiting commits are released.

## A primary's /health

A primary's `/health` lists every standby its replication port serves, beside the
replication block:

```json
{"status":"ok","replication":{"role":"primary","state":"streaming","ready":true, ...},
 "standbys":[{"node_id":"6f1c…","address":"127.0.0.1:40122","pg_port":5442,
   "history":"9a2e…","state":"streaming","sync_mode":"async","counts_for_sync":true,
   "applied":"0/1F4","durable":"0/1F4","applied_sequence":500,"durable_sequence":500,
   "lag_bytes":0,"lag_secs":0.0,"last_seen":1761050000}]}
```

- `state` is `streaming` (following) or `bootstrapping` (downloading its first
  copy, `history` null, `counts_for_sync` false).
- `applied` / `durable` are LSN text; `applied_sequence` / `durable_sequence` the
  same positions as numbers. Both only move forward: a late or stale heartbeat
  can never move them back.
- `lag_bytes` is the primary's sequence minus `applied_sequence` (write
  operations behind); `lag_secs` is how long the standby has not held everything
  the primary had written (0 while it does); `last_seen` is the Unix time of its
  last `Hello` or heartbeat.
- `sync_mode` is the mode the standby was configured with, informational only:
  the primary's own `sync_mode` decides what a commit waits for.
- A standby is listed while it has a session and leaves the list when its
  connection ends. The SQL view `pg_replication_standbys` reads the same
  registry.
- `source` is where its last poll was served from: `wal` (the primary's
  RocksDB WAL) or `archive` (its WAL archive, filling a gap the WAL no longer
  holds; see [Recovering from archived WAL](#recovering-from-archived-wal)).
- Both roles' `/health` also carry an `archive` object (next section), beside
  the replication block, never inside it. A cascading standby's `/health` also
  says `"cascade": true` and lists its downstream standbys as `standbys`.

## Archived WAL and the recovery window

Every write group a node applies is also **archived**: sealed into rotating,
self-describing segment files beside its data directory and kept for a
**recovery window** (default 7 days), bounded by disk. This is the database's
archived redo. A primary serving its replication port archives its own writes;
every standby archives the write groups it applies, so a standby's segments
hold, frame for frame, the bytes its primary archived for the same sequences.
The archive is read back to fill a reconnecting standby's gap, by `heliosdb-nano
recover`, and by archive-only standbys: see [Recovering from archived
WAL](#recovering-from-archived-wal).

| Oracle | HeliosDB-Nano |
|---|---|
| Archived redo log | A segment, `<dir>/<history>/<epoch>/<first:020>-<last:020>.hseg` |
| `LOG_ARCHIVE_DEST_n` | `[replication.archive] dir` / `--archive-dir` (default `<data dir>.archive`) |
| RMAN catalog / `V$ARCHIVED_LOG` | `SELECT * FROM heliosdb_archived_wal`, `heliosdb-nano archive list` |
| `V$ARCHIVE_GAP` | `SELECT * FROM heliosdb_archive_gaps`, `heliosdb-nano archive gaps` |
| `CONFIGURE RETENTION POLICY TO RECOVERY WINDOW OF 7 DAYS` | `recovery_window = "7d"`; `SELECT * FROM heliosdb_recovery_window` |
| `RMAN> CROSSCHECK` / `VALIDATE ARCHIVELOG ALL` | `heliosdb-nano archive verify` / `archive verify --deep` |
| `DELETE OBSOLETE` | The running node's pruner; `heliosdb-nano archive prune` offline |
| `DB_RECOVERY_FILE_DEST_SIZE` | `max_bytes`, `disk_reserve` (a full archive shortens the window, it never stops the primary) |

### Segments

A segment is sealed when it would pass `segment_max_bytes` (default 64 MiB), as
soon as it reaches it, or when it is older than `segment_max_secs` (default
300). `segment_max_bytes` is a target, not a limit: a single write group never
splits, so a larger one gets a segment of its own — the open segment is sealed
before it, and its own right after it — and no write group is ever left out of
the archive for its size. A segment's header names the dataset history, the
epoch, the first sequence, the node and (for an encrypted dataset) which
dataset key sealed it; its footer the last sequence, the number
of write groups, when the first and the last were **observed** by the archiver
(RocksDB records no commit time, so nothing here is called one), and a SHA-256
over the whole file. Each frame is one write group exactly as the replication
connection carries it, digest included, so every frame is verified on its own.
On an encrypted dataset every frame is sealed: keys inside a write group are
plaintext data, so the whole frame is sealed, under a random key of the segment
that is wrapped under the configured dataset key. A segment therefore opens with
the dataset key configured when it was written, also after
`ALTER SYSTEM ROTATE DATA KEY`; keep a retired key as long as you keep segments
written under it. Releases up to 5.5.0 refuse these segments (`unknown header
flags`), so upgrade the nodes that read an archive before the one that writes
it. Files are mode 0600 in 0700 directories.

A segment being written is `<first>-open.hseg.partial`; it is sealed by writing
its footer, fsyncing and renaming it. The frames are fsynced at every seal and
every `fsync_bytes` (default 8 MiB) in between: the archive's durability is
secondary to the store's own WAL, which keeps everything the archiver has not
read yet for `[replication.physical] wal_retention_secs`. After a crash the
next start repairs the open segment — every intact frame is kept, the torn tail
is cut, the rest is sealed (`archive: repaired the open segment …`) — and the
archive continues right after it.

An empty archive on a primary that already holds data starts at the primary's
current position: take a snapshot (a standby's bootstrap copy is one) for the
history before it. When the archive lacks an interval the store no longer holds
(the node was down longer than `wal_retention_secs`, say), the archiver logs
`archive gap <from>..<to>: the store no longer holds it`, lists it in
`heliosdb_archive_gaps`, and continues from what the store still has.

### The recovery window, and why it can be shortened

Every `prune_interval_secs` (default 60) and after each seal, the pruner:

1. removes segments whose newest write group was observed before
   `now - recovery_window` — expected, silent;
2. removes the oldest segments while the archive holds more than `max_bytes`;
3. removes the oldest segments while the filesystem's free space is below
   `disk_reserve` (a percentage of the filesystem's size, or a size — with the
   default `"10%"`, any filesystem that is 90% or more full triggers this even
   if tens or hundreds of GiB remain free),
   measured again after each removal.

Steps 2 and 3 remove segments the window still covers: the recovery window is
**shortened**. The primary's writes are never held back for the archive —
there is no check in the write path and no back-pressure. Instead the node
warns once per episode, `recovery window shortened to <effective>: <reason>`,
counts `pruned_inside_window_total`, and `heliosdb_recovery_window` shows
`shortened = true`, state `shortened`. When everything that was pruned would
have expired anyway the episode ends (`recovery window restored to …`, INFO);
a later shortening warns again. A shortened window means the archive reaches
back less far than configured: raise `max_bytes`, free disk space or move the
archive to a larger filesystem.

The newest sealed segment and corrupt files are never pruned (removing a corrupt
file is the operator's call). A segment a connected standby still needs is
skipped by steps 2 and 3 while it is inside the window; beyond the window it is
pruned, and that standby, if it falls that far behind, needs recovery.

`heliosdb_recovery_window` (one row): `enabled`, `archive_dir`,
`configured_window_secs`, `effective_window_secs` (now minus the oldest retained
observation), `oldest_retained_at`, `newest_sealed_at`, `segments`,
`bytes_retained`, `max_bytes`, `disk_reserve_bytes`, `free_bytes`,
`pruned_inside_window_total`, `shortened`, and `state`: `ok`, `shortened`, `gap`
(the archive lacks an interval) or `disabled`.

`/health` carries the summary as a sibling of the replication block:

```json
{"status":"ok","replication":{...},
 "archive":{"enabled":true,"segments":42,"bytes_retained":187654321,
            "effective_window_secs":604211,"shortened":false,"gaps":0}}
```

### Settings

`[replication.archive]` in the config file; each key has a `start` flag, which
wins over the file:

| Key | Flag | Default | |
|---|---|---|---|
| `enabled` | `--archive[=BOOL]` | `true` | applies to a primary serving its replication port and to a standby |
| `dir` | `--archive-dir` | `<data dir>.archive` | refused inside the data directory and on the physical export directory |
| `segment_max_bytes` | `--archive-segment-max-bytes` | `"64MiB"` | 4KiB..=4GiB; a target: a larger write group gets a segment of its own |
| `segment_max_secs` | `--archive-segment-max-secs` | `300` | 1..=86400 |
| `poll_ms` | `--archive-poll-ms` | `1000` | a primary's archiver reads its WAL this often (10..=60000) |
| `fsync_bytes` | `--archive-fsync-bytes` | `"8MiB"` | 4KiB..=4GiB |
| `recovery_window` | `--archive-recovery-window` | `"7d"` | seconds, or a number with one of the suffixes s, m, h, d, w; 1s..=3650d |
| `max_bytes` | `--archive-max-bytes` | `"unlimited"` | or a size |
| `disk_reserve` | `--archive-disk-reserve` | `"10%"` | a percentage of the filesystem (0..99) or a size |
| `prune_interval_secs` | `--archive-prune-interval-secs` | `60` | 1..=86400 |

Each node archives into its own directory: the archiver holds a lock
(`archiver.lock`) on it, and a second node pointed at the same directory runs
without an archive and says so.

### The `archive` command

Offline: it reads the files only and takes no database lock.

```bash
heliosdb-nano archive list   --data-dir /var/lib/heliosdb/data      # or --archive-dir DIR, --config FILE; --json
heliosdb-nano archive verify --archive-dir /backup/archive           # header and footer of every segment
heliosdb-nano archive verify --archive-dir /backup/archive --deep --key-file /etc/heliosdb/dataset.key
heliosdb-nano archive gaps   --archive-dir /backup/archive --from 1048576
heliosdb-nano archive prune  --data-dir /var/lib/heliosdb/data --dry-run
```

- `--archive-dir` defaults like the node's own: `[replication.archive] dir` of
  `--config`, else `<data dir>.archive` beside `--data-dir` (or the config's
  `[storage] path`).
- `verify` checks every segment's header and footer (magic, both hashes, the
  size, the name, the history and epoch of its directory); `--deep` also
  re-hashes each file and decodes every frame, which on an encrypted dataset
  needs the dataset key (`--key-file`, or the config's `[encryption]`). It exits
  1 and names the first failing file; `--keep-going` lists all of them.
- `gaps` lists the intervals the archive lacks and why: a hole between
  segments, a corrupt segment, or what the archiver recorded.
- `prune` applies the configured policy (`--recovery-window`, `--max-bytes`,
  `--disk-reserve` override it) and is refused while a node runs on the
  directory — a running node prunes its own archive. `--dry-run` changes
  nothing.
- A directory of segments copied from another host is just a directory to
  `list` and `verify`: a segment filed under the wrong history or epoch is
  named (`other history`, `other epoch`), never trusted.

### Design note: no catalog database

The plan sketched catalog rows in the node-local column family. They are not
needed: a segment's header and footer describe it completely and names sort in
sequence order, so the catalog is rebuilt by scanning the directory — at start,
by the `archive` command, on another host — and kept in memory while the node
runs. A primary has no node-local column family to keep one in, and a catalog
that could disagree with its files would only be one more thing to repair.

## Recovering from archived WAL

A segment carries write groups — deltas — numbered with the primary's
sequences, and every node of one dataset history archives the same groups at
the same boundaries. That makes the archive a second source a standby can be
advanced from, besides its primary's replication connection:

| Oracle | HeliosDB-Nano |
|---|---|
| FAL (fetch archive log: the primary ships a standby's gap from its archived logs) | **Gap fill**, automatic: the primary serves a reconnecting standby what its RocksDB WAL no longer holds from its WAL archive, on the same connection |
| `RECOVER STANDBY DATABASE` (until a sequence: `UNTIL SEQUENCE`) | `heliosdb-nano recover --data-dir DIR --from-archive SEGDIR… [--through SEQ]`, on a stopped standby |
| Managed recovery from archived logs (`ALTER DATABASE RECOVER MANAGED STANDBY DATABASE`, logs shipped by hand) | `start --replication-role standby --source archive --archive-source DIR…`: an archive-only standby |
| Cascaded standby | `[replication.physical] cascade = true` on a standby |

Every path applies a group exactly as a standby following its primary does: the
same verbatim write with the cursor in the same write group, the same rule that
a group must start right after the cursor, the same update of the standby's
in-memory indexes. A standby advanced from segments cannot be told apart from
one that streamed them, and it can go on following its primary from where the
segments left it. Only segments of the standby's own history and of the current
epoch are ever read.

### Gap fill from the primary's archive

A standby away longer than the primary's RocksDB WAL retention
(`[replication.physical] wal_retention_secs`) no longer needs a rebuild. When it
reconnects, the primary finds that its WAL starts after the standby's cursor
and serves the missing groups from its WAL archive instead: a contiguous run of
sealed segments of the current history and epoch that reaches from the
standby's next sequence to the WAL's floor. Each poll gathers groups up to the
standby's byte limit (a larger group alone, as from the WAL) and never goes
past the WAL's floor; every poll checks
again, so once the standby's cursor reaches what the WAL still holds it is
served from the WAL. The standby sees ordinary batches — nothing changes on its
side, and nothing on the wire. The primary logs
`replication: serving a receiver at sequence N from the WAL archive …` and,
later, `… is served from this primary's RocksDB WAL again`; its `/health` lists
the standby with `"source": "archive"` while that lasts, then `"wal"`.

Groups past the archive's sealed segments are still in its open segment: a
standby that needs them is told to come back (`SourceNotServing`, retried) and is
served once the segment is sealed (`segment_max_secs`, default 300). When the
archive cannot cover the gap either — it was pruned past the recovery window,
the archive is off, or it records a hole there — the standby is refused
`WalPruned` and goes to `needs_recovery`, and the refusal names the first
missing range and both floors:

> WAL pruned: … the receiver needs sequence 1043; sequences 1043..1820 are in
> neither this primary's RocksDB WAL nor its WAL archive (the archive holds from
> 1821, RocksDB holds from 2405; …): rebuild the standby …, or recover it from
> archived segments that cover the range (heliosdb-nano recover --from-archive)

Archive and WAL retention cooperate: the archive's `recovery_window` (default 7
days) decides how long a standby may be away; the WAL's own retention only has
to cover the archiver's lag.

### `heliosdb-nano recover`

Advance a STOPPED standby from segments copied into one or more directories —
from the primary, from another standby of the same history, from a backup —
with or without a reachable primary:

```bash
# Gather segments (any node's archive of the same history; copies may overlap).
mkdir /srv/recover && cp /backup/primary.archive/*/1/*.hseg /srv/recover/
heliosdb-nano archive verify --archive-dir /srv/recover --deep --key-file /etc/heliosdb/dataset.key
heliosdb-nano recover --data-dir /var/lib/heliosdb/standby --from-archive /srv/recover --config standby.toml
```

- **Offline.** A node running on the data directory holds its RocksDB lock, and
  `recover` refuses with the process that holds it: stop the standby first.
- **A standby, not a new one.** The data directory must be an installed physical
  standby. An empty or absent one is refused — *a standby starts from a snapshot
  of the primary (`start` bootstraps it); segments advance it* — and so is a
  primary's or a 4.41.x logical standby's directory.
- **Chain.** Starting after the standby's cursor, segments are matched by what
  their header and footer say (history, epoch, first and last sequence) wherever
  they are: in an archiver's `<history>/<epoch>/` layout or loose in the
  directory. Byte-identical copies (same SHA-256) count once; overlapping
  segments of different nodes are fine. Open (`.partial`) segments and files an
  archiver set aside as `.corrupt` are skipped and listed.
- **Verified before anything is applied.** Every segment of the chain is
  verified deep — the whole file against its SHA-256, every frame's digest,
  contiguity, history, epoch, and that a write group starts exactly at the
  cursor. A corrupt segment, or a segment of another dataset among the copies,
  is named and nothing is applied (exit 1). An encrypted dataset's segments are
  sealed: `--config` must name the dataset key (`[encryption]`).
- **Applied as a standby applies.** One line per segment. A segment's write
  groups are applied in runs of at most 32 MiB, as a streaming standby applies
  a poll, and the standby's WAL is fsynced once per segment. Every write group
  and the cursor that accounts for it are one write: a crash or an interrupt
  leaves the standby at a consistent cursor (the last one fsynced, or a later
  one), and running the command again continues from it — groups already
  applied are skipped by sequence, so a re-run is a no-op.
- **Ends with the position reached** and how fast: the last line gives the
  elapsed time and the archive bytes per second. `--through SEQ` stops after
  the last group that ends at or before `SEQ`. When the segments stop short of
  `--through`, or of the newest segment found, the command prints the missing
  range —
  `needs recovery: archive gap: sequences S..T are in none of the given
  directories` — and exits **2** (everything before the gap is applied).
- **`--then primary|stop`.** With `--then primary` (the default when
  `--primary-host` is given) the standby goes on to follow its primary from the
  new cursor, exactly as `start --replication-role standby` would, in this
  process; arguments after `--` are passed to `start` (its ports), and the
  replication token file, transfer limits and TLS flags given to `recover`
  itself are handed on unless those arguments set them. The primary may still
  hold a range the segments lacked. `--then stop` (the default otherwise) exits
  0: use it under a service manager, which then starts the node.

| Exit code | Meaning |
|---|---|
| 0 | the standby reached the newest segment found (or `--through`) |
| 1 | refused, nothing applied: a running node, not a standby, a corrupt or foreign segment, a missing key; or a failure part-way (the message names the durable position) |
| 2 | applied up to an archive gap, which is printed; also clap's exit code for a usage error |

`recover --from-primary` (below) shares the command; its exit codes add **3**.

### Archive-only standby (`--source archive`)

```bash
heliosdb-nano start --data-dir /var/lib/heliosdb/standby --port 5442 --http-port 8081 \
  --replication-role standby --source archive --archive-source /srv/shipped-segments
```

Managed recovery from archived logs: the standby opens no replication
connection at all (it needs no token and no `--primary-host`). It serves
read-only SQL and applies the segments that appear in its `--archive-source`
directories — copied by an operator, rsync or a shared filesystem — each
verified deep before it is applied. Its data directory must already be an
installed physical standby (start it once following its primary). It archives
what it applies into its own archive, as every standby does.

- **Posture.** While it applies, `recovering` with mode `archive` and progress
  `"<cursor> of <newest>"`; `streaming` is never reached.
  `heliosdb_standby_status.primary` and `/health`'s `replication.primary` read
  `archive:<dir>[,<dir>…]`; `pg_last_wal_replay_lsn()` is the applied cursor.
- **Readiness.** `lag_secs` is the time since the segment holding the cursor
  was last observed by the archiver that wrote it. `/ready` is 200 while it is
  at most `[replication] max_standby_lag`, else 503 with state `catching_up`.
  Segments are only visible once sealed, so give an archive-only standby a
  `max_standby_lag` larger than its primary's `segment_max_secs` plus the
  shipping interval.
- **Gaps.** A segment missing from the directories leaves it in
  `needs_recovery`, naming the range (`archive gap S..T: no segment in … holds
  it`); it stays up (`on_unrecoverable` does not apply to a gap) and resumes by
  itself as soon as the segment appears. A corrupt segment, or one of another
  dataset, blocks it the same way, named, until it is moved out. Ship segments
  atomically (copy to a temporary name, then rename to `….hseg`; rsync does
  this by default): a file caught half-copied fails its verification and blocks
  the standby until the copy completes.
- `--source primary` (the default) is the ordinary standby.

### Cascading standbys

```toml
# standby A: follows the primary, serves standby B on its own replication port
[replication]
replication_port = 5443
[replication.physical]
cascade = true
```

A standby with `cascade = true` serves its replication port like a primary
(same token; TLS with `--replication-tls`, or loopback): a downstream standby
bootstraps from it (`--primary-host` = the cascading standby's
`replication_port`) and follows it. What it serves is the primary's:

- its WAL records are stripped of everything the standby wrote into its own
  node-local column family (its cursor, its posture), re-framed with the
  primary's sequence numbers and digest — byte for byte the primary's write
  groups;
- its bootstrap copies are its store with the node-local column family dropped
  from the copy: the primary's default column family at the standby's cursor;
- the downstream standby therefore sees the primary's history, epoch and
  sequence numbers, and could follow the primary itself from the same cursor.

What the cascading standby's own WAL no longer holds (a standby keeps no
archived WAL) is served from its own WAL archive, as a primary fills a gap. Its
`/health` says `"cascade": true` while its cascading port serves (an online
promotion stops it; one that is aborted starts it again, and `cascade` is
absent if that fails) and lists its downstream standbys; it needs a private
export directory (`[replication.physical] export_dir`, default `<data
dir>.physical-export`). Cascading is off by default.

## Rebuilding from the primary: `recover --from-primary`

Oracle's `RECOVER STANDBY DATABASE FROM SERVICE`: a standby away longer than
its primary's recovery window, or whose directory was damaged, is brought back
by the cheapest route that is safe, and the command says which route it took
and what it moved.

```bash
heliosdb-nano recover --data-dir /var/lib/heliosdb/standby --from-primary \
  --primary-host 10.0.0.5:5433 --replication-token-file /etc/heliosdb/replication.token \
  --then stop
```

```
recover: standby 3f2a… at sequence 1 827 is behind the primary: WAL pruned: … the receiver needs sequence 1828; …
recover: fast-forward from the primary at 10.0.0.5:5433 (cut 31 897, 4 MiB leaves)
recover: 256 leaves, 1 017 MiB; 11 differ (4.3%), 44 MiB to ship
recover: leaves 17..203 applied (11 of 11, 44 MiB of 44 MiB)
recover: the standby is at sequence 31 897 (from 1 827; 11 of 256 leaves replaced, 44 MiB shipped, 4.3% of 1 017 MiB; 12.4 s)
```

It works on a STOPPED standby (a node running on the directory holds its
RocksDB lock and is named), over the primary's replication port with the
standby's token and TLS settings — the same flags as `resync`:
`--replication-token-file` (or `[replication] token_file` in `--config`),
`--primary-tls`, `--primary-ca`, `--primary-server-name`,
`--primary-client-cert`/`--primary-client-key`, and
`--allow-insecure-replication-remote` for plaintext off loopback.

**The ladder.**

1. **What the directory is.** An installed physical standby goes through the
   steps below. An absent or empty directory gets the primary's snapshot,
   exactly as `resync` (or a standby's first `start`) installs it. Anything
   else — a primary's directory, a 4.41.x logical standby, unrelated files — is
   refused (exit 1); a primary's directory is never replaced.
2. **Nothing to copy.** The standby asks the primary to resume at its cursor.
   When the primary still serves the next write group — from its WAL, or from
   its WAL archive — the command says `the primary still serves sequence N…:
   nothing to copy` and the standby simply follows (`--then primary`, or a
   `start`).
3. **Incremental fast-forward.** When the primary no longer holds that group
   (`WalPruned`, or a `Gap`), only the key ranges that differ travel (below).
4. **Full copy.** When the directory is no replica of the primary's dataset
   (`HistoryMismatch`, a stale epoch, a store that cannot be opened), when
   `--full` asks for it, or when the differing leaves hold more than
   `--full-copy-threshold` percent (default 50) of the primary's bytes — then a
   copy is cheaper. A refusal that says "later" (`TooManySessions`,
   `SourceNotServing`) is retried five times; `AuthFailed`, `Version` or a
   primary that cannot be reached end the command (exit 1), naming it.

**What travels in a fast-forward.** The primary takes a checkpoint of its
store — a leased export, like a bootstrap copy's, so a re-run within
`snapshot_export_lease_secs` continues the same cut `T`; a first run is served
a leased export of the same history that can still be continued from (another
standby's, or a bootstrap copy's) when there is one — scans it once and
cuts its default column family into **leaves** of `--leaf-bytes` (default
4 MiB, 64KiB..=256MiB) of keys and values, each with the SHA-256 of its pairs.
The standby scans its own store once against the same boundaries. Only the
leaves whose digests differ travel, each as an SST file the primary builds from
the checkpoint on request; the standby downloads a batch of 64 into its stage
directory (each verified by SHA-256; a file left by an interrupted run is
resumed by size), empties the batch's key ranges with range deletions, and
ingests the files — copied in, never moved or linked. Values are compared and
shipped as raw bytes: an encrypted dataset fast-forwards without the key (the
standby needs it to serve, as always). Finally the standby is **re-cut** at
`T`: its manifest and marker are rewritten and its cursor becomes
`{snapshot: T, source: T}`, so `start` resumes at `T` and the primary's WAL or
archive serves what was written meanwhile. The primary keeps serving reads and
writes throughout; the session is listed in its `/health` as `bootstrapping`
and never counts toward `min_acks`.

**Interrupted fast-forwards.** Replacing a leaf is two writes, so the
directory is between two cuts while a fast-forward runs. A record in the
standby's node-local column family is written before the first change and
removed by the very write that re-cuts the cursor. While it exists every other
use of the directory refuses it, naming the command that finishes it — a
`start` stays up in `needs_recovery` (`/ready` 503) with

> fast-forward from the primary interrupted at sequence 1827→31897: run
> `heliosdb-nano recover --from-primary --data-dir /var/lib/heliosdb/standby
> --primary-host 10.0.0.5:5433` to finish it

and `recover --from-archive`, `resync --resume-existing` and a cascaded export
refuse it too. Running the same command again finishes the job: the leaves
already replaced are skipped while the primary still leases that cut, and any
leaf is simply replaced again otherwise (its range is emptied first).

**The full copy.** Into the data directory when it holds nothing; otherwise
beside it, into `<DIR>.recover-full`, downloaded resumably like a bootstrap
copy. With `--replace` the old directory is moved to
`<DIR>.replaced-<UTC time>` (kept for you to inspect or remove; the command
prints its size) and the copy is moved into its place. Without `--replace` the
command stops after the copy is complete and prints the two `mv` commands
(exit 3); running it again with `--replace` uses that completed copy instead
of downloading another — as long as the primary still serves the copy's next
write group, which the command asks first. That answer holds when it is given:
nothing pins the copy's tail, so a primary that prunes past it before the
standby starts sends the standby to recovery again. A completed copy whose tail
the primary no longer holds (`WalPruned`, `Gap`, `GroupTooLarge`, `Diverged`),
of another history, or behind a promotion would be a standby nothing can
continue: the command says so ("the completed copy at … is older than what the
primary retains; copying again"), removes it and copies again. Any other answer
— a busy or shutting-down primary, a token or version problem, a superseded
primary — says nothing about the copy: it is kept and the command fails. When a
copy was adopted the summary says "adopted the completed copy at …, nothing
copied in this run". `--no-full-copy` never makes one: when one is needed
the command prints the estimate and exits 3, leaving everything as it was.

**Sizing.** The stage directory (`--stage-dir`, default
`<DIR>.recover-stage`, created owner-only, removed when done, never inside the
data directory) holds at most one batch: it needs `2 × leaf size × 64` free
(512 MiB with 4 MiB leaves). A full copy needs the primary's checkpoint size
plus 10% free beside the data directory; `<DIR>.replaced-*` holds the whole
old directory until you remove it. On the primary, the export pins the SST
files of its checkpoint while it is leased, and the plan costs one scan of it,
one plan at a time and outside the session limit, so streaming standbys keep
their slots (the standby asks every 300 ms until it is ready, and gives up
after 30 operation deadlines, naming the primary: retry later); leaf files are
built one at a time, inside the export.

**The standby's own archive** lacks the sequences the fast-forward skipped
(the command says so when the archive directory exists): the primary's
archive is authoritative for them. A standby cascaded from the recovered one
cannot follow it across that range either — its WAL lacks it — and is
recovered the same way, with `recover --from-primary` against it.

| Exit code | Meaning |
|---|---|
| 0 | done: nothing to copy, fast-forwarded, or a full copy installed (and swapped in with `--replace`) |
| 1 | refused or failed: a running node, a primary's directory, an unreachable or refusing primary, a stage directory without room; a failure part-way keeps the fast-forward's progress — run the command again |
| 2 | (`--from-archive` only) applied up to an archive gap; also clap's exit code for a usage error |
| 3 | a full copy is needed but was not applied: `--no-full-copy`, or the data directory is occupied and `--replace` was not given (the completed copy waits beside it) |

### Rewinding a former primary

Oracle's `REINSTATE DATABASE`, PostgreSQL's `pg_rewind`. A primary a standby
was promoted over — fenced by the promotion, or not (a forced promotion while
it was cut off) — holds the dataset's history byte for byte up to the
promotion point; only what diverged after it differs. `recover --from-primary`
on its STOPPED directory, against the primary promoted over it (the same
dataset history, a higher epoch), rewinds it in place into that primary's
standby:

```bash
heliosdb-nano recover --data-dir /var/lib/heliosdb/old-primary --from-primary \
  --primary-host 10.0.0.6:5433 --replication-token-file /etc/heliosdb/replication.token \
  --then stop
```

```
recover: /var/lib/heliosdb/old-primary is a fenced primary's directory (NANO-FENCED.json): a standby was promoted over it, at epoch 1; the primary at 10.0.0.6:5433 is at epoch 2: it is REWOUND in place into a standby of that primary — only what differs is shipped
recover: fast-forward from the primary at 10.0.0.6:5433 (cut 52 114, 4 MiB leaves)
recover: 256 leaves, 1 017 MiB; 3 differ (0.9%), 9 MiB to ship
recover: converted /var/lib/heliosdb/old-primary in place into a physical stage of history 6f1c… (from epoch 1, at its own sequence 51 990): the primary-only files are removed; the fence record is kept in the rewind's record
recover: leaves 0..255 applied (3 of 3, 9 MiB of 9 MiB)
recover: rewound the former primary (epoch 1 → 2; it was fenced by epoch 2 at its sequence 51 990; …): the primary was promoted after fencing it at its sequence 51 990, so nothing it committed is lost — it is all in the primary
recover: rewound the former primary into a standby at sequence 52 114 of the primary (epoch 1 → 2, from its own sequence 51 990; 3 of 256 leaves replaced, 9 MiB shipped, 0.9% of 1 017 MiB; 4.1 s)
```

What it does, in this order:

1. **Decides on the directory as it is.** The fast-forward's plan (the
   primary's leaves at a fresh cut `T`) and the digest pass over the former
   primary's store are made before anything changes: a divergence above
   `--full-copy-threshold`, an entry nobody accounts for (a directory, a
   symbolic link), a file hard-linked from outside this node's own leftover
   export checkpoints, or a store that does not open fall through to the full
   copy with nothing changed — beside the directory, swapped in with
   `--replace` (exit 3 without it), exactly as for a standby. A user's regular
   files beside the store (a `heliosdb-nano.toml`, a `server.key` — what the
   engine tolerates in a data directory) are kept where they are: a standby's
   stage keeps them too and never counts them (its manifest, its limits, its
   open's file check).
2. **Converts it in place**, in one synced write of the node-local family: a
   cursor at an unknown position (nothing ever tails from it), the
   fast-forward's record and the rewind's own record (its epoch, its own last
   sequence, a copy of `NANO-FENCED.json`). From that write on the engine
   refuses the directory in every mode but the standby's, and every `start`
   refuses it naming this command. Then the primary-only files go: its
   history and fence records, RocksDB's archived WAL (`archive/`), the HNSW
   dump cache (`hnsw_snapshots/`), an empty `lockfree_wal/`, RocksDB's
   temporaries, and this node's own leftover export checkpoints that
   hard-link its files (beside it, in `<data dir>.physical-export`); and an
   interim physical marker is written.
3. **Fast-forwards** the leaves that differ and **re-cuts** the stage at `T`,
   as for a standby; the re-cut removes the rewind's record and keeps a copy
   of it (`rewound`, node-local) for diagnosis.

The logical WAL needs no step of its own: its keys are part of the replicated
keyspace, so the old primary's own entries after the promotion are leaves that
differ, replaced by the new primary's. A source of another dataset history is
refused (a primary's directory is never replaced by another dataset), and so
is a source at the directory's own epoch (it was not promoted over it) or a
lower one (the source is the superseded node). `--full` (with `--replace`)
rebuilds the directory by a full copy instead.

A rewind killed at any point is finished by running the same command again,
whichever step it stopped at (the store's rewind record classifies the
directory). The former primary's own WAL archive keeps its epoch's segments,
including any it archived after the promotion point when it was not fenced;
they are not part of the new primary's history.

## Verifying a standby: `standby verify`

The byte-identity audit of the plan ("Verification" §3): prove that a STOPPED
standby's replicated keyspace — its whole default column family, the
primary's bytes — is identical to its primary's at one sequence, or name the
key ranges where it is not.

```bash
heliosdb-nano standby verify --data-dir /var/lib/heliosdb/standby \
  --against 10.0.0.5:5433 --replication-token-file /etc/heliosdb/replication.token
```

```
standby verify: the physical standby /var/lib/heliosdb/standby (history 3f2a…, epoch 1) is at sequence 1 827
standby verify: the primary at 10.0.0.5:5433 pinned its snapshot 9c41… at sequence 1 913: 256 leaves of 4 MiB, 1 017 MiB
standby verify: applied the primary's write groups 1 828..1 913 (86 groups), as a start would apply them
standby verify: identical at sequence 1 913 (256 leaves, 1 066 401 792 bytes compared; 9.8 s)
```

How it proves it:

1. It holds the standby: an installed physical standby that no process runs
   (a running one is refused, naming the process holding its lock), with no
   interrupted fast-forward or promotion; its store stays locked until the
   end, so no `start` can race the comparison.
2. It asks the primary to resume at the standby's cursor — the standby's last
   write group verified by content — so a primary that no longer serves it
   (WAL pruned and not in its archive, a promotion since) is refused at once,
   with the `recover --from-primary` command to run first.
3. The primary pins a snapshot (a leased checkpoint export, as for a
   fast-forward) at its current sequence `P` and sends its **leaf plan**: one
   SHA-256 per leaf of `--leaf-bytes` (default 4 MiB) of its default column
   family. Nothing else: no leaf file is built, nothing is shipped, the
   primary is never modified. An idle primary's `P` is the standby's own
   cursor; serving a session there is a capability of this release
   (`CAP_FAST_FORWARD_AT_CUT`), and a primary of an older release is refused
   plainly ("upgrade the primary").
4. The standby is brought to exactly `P` by the tail a `start` would apply —
   the same write groups, applied the same way — and not one group further.
   It is applied offline, as `recover` and `promote` apply theirs, so a
   standby that keeps its own WAL archive records those sequences there as a
   gap at its next start (the command says so): a recovery from that archive
   cannot cross the gap — recover across it from the primary's archive, which
   holds the range — and a standby cascaded from this one is served the range
   from this standby's WAL while that holds it, never from its archive.
5. The standby digests its own default column family against the same
   boundaries. Its node-local state (cursor, archive catalog) lives in another
   column family and is never part of the comparison.

When a leaf differs, every differing leaf is listed (the first 64 in detail)
with its key range, both digests, the keys each side holds there and the
standby's first and last key in it; the remedy is a full copy beside the
directory (`recover --from-primary --full --replace`). `--json` prints the
verdict as one object on stdout (`result` = `identical`, `different` or
`not_verified`; keys in hex) and the progress on stderr. `--against` defaults
to the standby's `[replication] primary_host`; the token and TLS flags are
`recover`'s. Against a cascading standby the comparison is in the primary's
numbering, as everything a cascade serves.

| Exit code | Meaning |
|---|---|
| 0 | identical at the primary's cut |
| 1 | a leaf differs: the standby is not a copy of its primary |
| 2 | not verified: refused (a running standby, no standby, an interrupted fast-forward or promotion, a primary that no longer serves the tail or follows another epoch) or failed (transport, storage); also clap's exit code for a usage error |

## Promotion and the epoch

A standby becomes the primary of its dataset in one of two ways:
`SELECT pg_promote(wait, wait_seconds)` on a RUNNING standby (online, below),
or `heliosdb-nano promote` on a STOPPED one (offline). Both use the same
conversion. Every promotion raises the dataset's **epoch** by one; the dataset
**history** stays the same (a promotion never mints a new history id: the
epoch says which incarnation of the history a node is at).

| Oracle | PostgreSQL | HeliosDB-Nano |
|---|---|---|
| Incarnation | Timeline (`timeline_id`) | Epoch: `repl:epoch` in the dataset, `pg_control_checkpoint().timeline_id`, `epoch` of `/health` and `heliosdb_standby_status`, `heliosdb-nano status --data-dir DIR` |
| `SWITCHOVER TO` | `pg_promote(true, N)` with the old primary reachable | `SELECT pg_promote(true, N)` on the running standby, or `promote --data-dir DIR` on a stopped one (the old primary is fenced first) |
| `FAILOVER TO` | `pg_promote()` with the old primary lost | `SELECT pg_promote(true, N)` with `[replication] promote_without_fence = "allow"` (the default), or `promote --data-dir DIR --force` (`--no-fence` for a rehearsal on a cloned directory) |
| Reinstate the old primary | `pg_rewind` | `recover --from-primary` on its directory: rewound in place by fast-forward (`--full --replace` for a full copy instead) |
| `SWITCHOVER TO` | `pg_promote(true, N)` on the standby, then `pg_rewind` and a restart of the old primary | `SWITCHOVER TO '<standby>'` on the primary: both, in one command, in-process |
| — | `pg_promote(wait, seconds)` | `SELECT pg_promote(wait, wait_seconds)` on the running standby, in an administrator's session (its admin socket, or TLS as a superuser role with a password) |

### Online: `SELECT pg_promote(wait, wait_seconds)`

```sql
-- on the RUNNING standby, in an administrator's session: its admin socket,
-- or TLS as a superuser role with a password (42501 otherwise)
SELECT pg_promote(true, 60);   -- t once it serves as the primary
SELECT pg_promote(false, 60);  -- t at once: the promotion was started
SELECT pg_promote(true);       -- wait_seconds defaults to 60
SELECT pg_promote();           -- wait defaults to true
```

One row, one `boolean` column named `pg_promote`, as in PostgreSQL. It is
answered by the PostgreSQL session itself (simple and extended protocol),
with literal arguments; through the embedded API, or inside another
statement, it is refused (SQLSTATE 55000). It is never cached.

- `wait = true` answers `t` once the store was reopened as the primary's and
  the listeners serve it — a NEW connection then starts with
  `in_hot_standby = off`, answers `pg_is_in_recovery() = f` and
  `pg_control_checkpoint().timeline_id = E+1`. If `wait_seconds` (1 to 3600)
  runs out first it answers `f` and the promotion goes on (PostgreSQL's
  semantics): poll `pg_is_in_recovery()` on a new connection.
- `wait = false` answers `t` at once; the promotion runs in the background.
- Known limitation (sprinter `ccebc95977f1`, not specific to promotion): a
  statement that runs inside the engine for a long time holds its server
  worker thread, and connections that thread had queued — including the one
  carrying `pg_promote` — wait until the statement ends. On a standby with a
  very long query running, promote it offline (`promote --data-dir DIR`) or
  end the query first.
- Refused with SQLSTATE 55000, nothing changed: on a primary ("this node is
  already the primary (epoch E)"); on a standby that is not `streaming` (or
  `reconnecting` within `max_standby_lag`) — `needs_recovery`, `recovering`,
  `connecting` — or that carries an interrupted fast-forward, naming its
  posture and the `recover` command; while another promotion runs ("a
  promotion is in progress since …"); on an archive-only standby (promote it
  offline); when its replication port cannot be bound, or it would serve it
  in plaintext where the pair replicates over TLS (see TLS below).
  `wait_seconds` out of range is 22023.
- The calling session is answered, then closed (FATAL 57P01): its startup
  told its client `in_hot_standby = on`. Every OTHER session of the standby's
  store is ended with FATAL 57P01 before the primary is fenced
  ("terminating connection: this standby is being promoted to primary (epoch
  E+1); reconnect") — pushed, so an idle pooled connection redials at once; a
  session mid-statement finishes its statement and is answered first, and
  the promotion waits for it (step 3).

What it does, each step logged on one `promote: …` line:

1. **Preflight, then `state = promoting`.** Nothing changes on a refusal: the
   standby's posture, its store, the primary configuration it would run with
   (see TLS below) are checked, and the replication port it will serve as the
   primary is BOUND now — a port in use refuses the promotion. Then `/ready`
   answers 503, `/health` `state = "promoting"` (`role = "standby"` until
   step 8, then the primary's block at the new epoch),
   `heliosdb_require_ready()` and data reads 55000.
2. **Sessions off the store.** New connections are served the empty
   placeholder a standby serves before its store exists — they are answered
   as a standby that is not ready: `pg_is_in_recovery()` is `t`,
   `heliosdb_require_ready()` 55000 "promoting", `SHOW` answers, data
   statements 55000 — and every session of the store but the caller's is
   told to end with FATAL 57P01 (pushed, so an idle pooled connection redials
   at once).
3. **Wait for those sessions to be gone**, at most `wait_seconds`, while the
   receiver keeps applying. A session mid-statement finishes its statement
   and gets its answer first: a statement is waited for, never cut short
   (only a connection still authenticating is closed by force). If one is
   still there when `wait_seconds` runs out, the promotion is ABORTED before
   the primary was fenced (55000 naming the sessions; re-run with a larger
   N once their statements end).
4. **Fence through the live session, then catch up.** The standby's receiver
   renews its replication session under the promotion's identity (the random
   UUID the offline `promote` keeps in the node-local family, so a later
   re-run of the same promotion is answered the same `Fenced`), proves the
   tail with one poll, sends `Fence { E+1 }`, and keeps following the fenced
   primary until its durable cursor holds the primary's final sequence.
   - `promote_without_fence` applies ONLY to a primary that cannot be
     reached: the receiver has no live session to it (it is down, the
     renewal cannot connect) for `[replication] promote_fence_timeout`
     (default `10s`). `"allow"` (default, `FAILOVER`) then promotes with what
     the standby holds and logs a WARNING naming the last sequence it has
     (`repl:epoch` records `fenced = false`); `"refuse"` (a cluster promoted
     by `SWITCHOVER` only) aborts with 55000 "the primary at H did not answer
     the fence (…)" naming `heliosdb-nano promote --force` and the setting.
   - A primary that ANSWERS is never promoted past: once it answers, or once
     the fence was sent, the standby waits for `Fenced` at least the
     primary's own bound for answering it (its write drain, 30 s, its archive
     seal, 15 s, and one frame, 30 s: 75 s), whatever `wait_seconds` — the
     caller gets `f` meanwhile and the promotion goes on. A fence left
     incomplete (`SourceNotServing`) or a broken session is asked again on a
     new session; a fence the primary REFUSES (another promotion fenced it,
     it is at a newer epoch, another dataset) aborts the promotion.
   - After `Fenced` the promotion never goes ahead unfenced. If the fenced
     primary becomes unreachable before the standby holds its final
     sequence, the promotion aborts naming the facts: the old primary IS
     fenced at its final sequence F, this standby holds through H; re-run
     `SELECT pg_promote` once it is reachable (it answers the same `Fenced`
     and the catch-up resumes), or accept losing H+1..=F with `heliosdb-nano
     promote --force`.
5. **Replication stops**: the receiver (its in-flight run completes, its
   cursor is durable), the standby's archiver (its last epoch-E segment is
   sealed through that cursor), the cascading port if the standby has one.
6. **The store is closed.** Only the runtime's own handles are left by now;
   one that persists is a bug, logged at ERROR with the holders — the
   promotion keeps waiting once the old primary is fenced (and aborts if it
   is not).
7. **Conversion** under the record `NANO-PROMOTION.json`, exactly as the
   offline `promote` converts (below).
8. **Reopen as the primary**, in the same process: the primary's
   configuration is the standby's with `replication.role = primary` (its
   `replication_port`, token, TLS and archive settings; the physical source
   enabled as a primary start enables it, its export directory created
   beside the data directory now; the primary WAL retention of
   `[replication.physical]`); the replication port bound at the preflight
   (a cascading standby's, its cascading source's until step 5, is bound
   here) serves the new epoch, the archiver writes
   `<archive>/<history>/<E+1>/`, `/health` reports `role = "primary"`,
   `epoch = E+1`. The listeners were never closed; the sessions the
   placeholder served meanwhile are ended too, so they redial the primary.

Every abort says whether the old primary is fenced (NOT, MAY be — a fence
was sent and its answer never arrived —, or IS, at its final sequence) and
names the next command. A failure BEFORE the record restores the standby —
its store is served again (its receiver never stopped), or, when
replication had stopped, its receiver starts again once the store is closed
(after `wait_seconds` at most, the holders logged) and its cascading port
serves its downstream standbys again — and answers 55000. A failure AFTER it
(steps 7-8), a panic included, ends the process with exit code 2 and the
exact command in the log: `start` refuses the directory until `heliosdb-nano
promote --data-dir DIR` finished the conversion; then `heliosdb-nano start
--replication-role primary --data-dir DIR`. No half-converted store is ever
served. The HTTP endpoint of a standby promoted online keeps serving health
and readiness only (`/health`, `/ready`, `/version`) until its next start; the
REST/MCP surface is mounted when a node starts as a primary.

**TLS.** A standby's `[replication] tls_enabled` / `tls_cert_path` /
`tls_key_path` (`--replication-tls`, `--replication-tls-cert`,
`--replication-tls-key`) are the keys it serves its replication port with
once it is promoted (no warning is printed for them on a standby that does
not cascade). A standby that replicates from its primary over TLS
(`--primary-tls`) and would serve in plaintext once promoted is refused at
the preflight, naming those keys: configure them (or the PostgreSQL pair)
and restart it before it is promoted.

Give the standby its own `--replication-port` (`[replication]
replication_port`): it is the port it serves its standbys on once promoted.

**HeliosDB Proxy.** Proxy promotes by sending exactly `SELECT pg_promote(true,
N)` to the standby it chose and, right after the `t`, opening a fresh
connection that must answer `pg_is_in_recovery() = f` (it polls every 500 ms
within `N`). The session that sends it must be an administrator's: from another
host that is a TLS connection as a superuser role with a password (the standby
started with `--tls-cert` / `--tls-key` and `--auth scram-sha-256`); a `trust`
or plaintext session is refused with 42501. Point Proxy's promotion at it:

```toml
# HeliosDB Proxy
[auto_promote]
method = "pg_promote"
```

On the Nano standbys, keep `promote_without_fence = "allow"` for automatic
failover (Proxy promotes precisely when the primary is gone; stopping a
partitioned old primary stays the operator's STONITH), or set `"refuse"` when
only planned switchovers may promote. Proxy routes writes to the node with the
strictly highest `timeline_id`.

### SWITCHOVER: both roles in one command

Oracle Data Guard's `SWITCHOVER`, run on the PRIMARY by an administrator's
session: on the server's admin socket (`<data-dir>/.s.hdb.admin`, the server's
own operating-system user as role `postgres`, no password), or over TLS as a
superuser role that logged in with SCRAM or a password. Any other session —
plain TCP, `trust` — is refused with SQLSTATE 42501 (see
[the admin socket and who may administer](authentication.md#the-admin-socket-and-who-may-administer)):

```sql
-- on the primary
SWITCHOVER CHECK TO '3f2a…';   -- the preflight only: one row per check, nothing changes
SWITCHOVER TO '3f2a…';         -- the standby becomes the primary, this primary its standby
```

The target is a standby of this primary, named by its node id or its
replication address as the primary's `/health` `standbys` list shows them, or
by its alias. `SWITCHOVER CHECK TO` answers `check`, `ok`, `detail` for EVERY
check, in this order, whatever failed (a check that could not be made because
one before it failed is listed, failed, `not checked: …`):

| check | passes when |
|---|---|
| `primary` | this node is a primary, not fenced, no switchover under way |
| `demotable` | a persistent store and a replication port; no MySQL listener and no `--dump-on-shutdown` (a standby serves neither) |
| `rewind` | this node's directory could be rewound in place once its store is released — the rewind's own census, read-only. Refused: a directory nobody accounts for, a symbolic link, a non-empty `lockfree_wal/`, a store file hard-linked from outside this node's own export checkpoints (a `cp -al` / `rsync --link-dest` backup), a regular file under a RocksDB name (by the engine's own list: `METADB-*`, `archive` …) or a primary-local one. A user's regular files beside the store (a `heliosdb-nano.toml`, a `server.key`) are kept and never block it |
| `target` | exactly one registered standby has that name |
| `streaming` | it streams within `[replication] max_standby_lag` |
| `online promotion` | its session offers it (`CAP_PROMOTE`) |
| `target preflight` | the standby's own promotion preflight passes — asked over its session in the check form, which changes nothing there (its replication port is bound and closed at once, no promotion identity is kept) |
| `follow` | this node, demoted, can follow the address the target will serve its replication port on: it resolves, the transport is allowed, and a pair that replicated over TLS keeps doing so (this node needs `--primary-tls` and `--primary-ca` for the new primary's certificate) |
| `other standby` / `other standbys` | one row per OTHER standby of this primary — it keeps following a node that becomes a standby, so it is rebuilt against the new primary afterwards (`recover --from-primary --primary-host <new> --replace --then stop`, a fast-forward, then a `start` with `--replication-role standby --primary-host <new>`); or one row saying there is none |

`SWITCHOVER TO` runs the same checks (a failure is 55000 naming it, nothing
changed), then, on a task of its own (a caller that disconnects abandons
nothing):

1. asks the standby to promote itself over its live replication session (a
   `PromoteRequest`, carrying the bound its answer must come within); a
   refusal, or a request that never reached the standby, is 55000 with
   nothing changed. A request the standby TOOK whose answer is lost (its
   session ended, or the answer outlasted its bound) is never "nothing
   changed": the standby may be promoting, and step 2 settles it;
2. the standby runs its online promotion (as `SELECT pg_promote` would, but
   never without the fence of this primary): it fences this primary (writes
   refused, sessions ended with FATAL 57P01, the archive sealed through the
   final sequence), catches up to that sequence, converts and serves as the
   primary of the next epoch;
3. this primary is demoted in-process: its sessions off the store, its
   replication source and archiver stopped, its HTTP surface restarted
   health-only (every HTTP connection closed with it — an idle keep-alive
   client or a WebSocket holds the store otherwise), the store released,
   rewound against the new primary (see [Rewinding a former primary](#rewinding-a-former-primary):
   after a clean fence only what the new primary wrote since travels), and
   reopened as a physical standby following it — `pg_is_in_recovery()` = `t`,
   `in_hot_standby` = `on`, `/ready` by the standby rule;
4. answers the caller one row (`new_primary`, `epoch`, `final_sequence`,
   `this_node`, `other_standbys` — what to run for each, or `none`), then ends
   its session with FATAL 57P01, like a promotion's.

Each node's new role is recorded BESIDE its data directory,
`<data dir>.role.toml` (mode 0600): `[replication] role`, for the standby
`primary_host` and, when the pair replicated over TLS, `primary_tls`,
`primary_tls_ca_path` and `primary_tls_server_name`; and `[directory]` — the
dataset history, the epoch and the store's identity (RocksDB's `IDENTITY`) of
the directory it was written for. `start` applies it over the configuration
file (said at WARN), so a restart starts each node as what the switchover made
it, with no `--replication-role` needed — and only to that directory:

- a directory that is missing, empty or holds no store, or one rebuilt,
  restored or recovered since (another history, epoch or identity), refuses
  the start (exit 2) naming the file — an old node's role is never given to a
  new directory;
- a `--replication-role` or `--primary-host` on the command line that
  contradicts it refuses the start, naming the file (never silently overridden
  either way); one that agrees is accepted;
- `promote`, `SELECT pg_promote` and `recover --from-primary` / `--from-archive`
  rewrite an override they find (the role and binding they leave the
  directory in).

The record sits beside the directory the data path RESOLVES to (a
`--data-dir` given through a symbolic link and given canonically name the same
record). The configuration file itself is never edited; delete the override to
go back to it. A second `SWITCHOVER TO` from the new primary swaps the roles
back (each switchover raises the epoch).

**Supervisors (systemd and the like).** A unit whose `ExecStart` passes
`--replication-role` (or `--primary-host`) is refused after a switchover that
changed the node's role (exit 2, naming the record) — never silently started in
the role the unit says. Give the role in the configuration file instead
(`[replication] role`, `primary_host`; the record applies over it), or drop
those two flags from `ExecStart` so the record supplies them: the same unit
then restarts either node in whatever role the last switchover left it. A
`--daemon` start resolves the record once and hands its child the role it
resolved, which agrees with it. `recover` follows over the TLS the record
names (`primary_tls`, its CA and server name) unless its command line names
its own.

Failure handling, never two writable primaries:

- before the standby took the request: nothing changed (55000 naming the
  check, or the standby's refusal);
- the standby took it but never fenced this primary (its promotion refused or
  aborted, or never started): this node is still the primary, said so; if the
  standby fences it later it stays fenced. Until that late fence can no longer
  come (the promotion's deadline and the fence's own bound) the switchover's
  slot stays closed — `SWITCHOVER` and `SWITCHOVER CHECK` say until when — so
  a retry to another standby never takes the first one's late fence for its
  own. A switchover accepts only ITS promotion's fence: the answer names the
  promotion's identity, and a fence by any other (even of the same epoch) ends
  the switchover with this node fenced, naming the primary to recover from;
- fenced, but the new primary does not come up, or the demotion stops before
  the directory changed (sessions, services or the store not released in
  time, or a rewind that stopped before its conversion's one write — its store
  is reopened, fenced): this node stays the FENCED primary, up, serving reads
  (its full HTTP surface back); the error (and the log, at ERROR) names, with
  the token file and the pair's TLS flags,
  `heliosdb-nano recover --from-primary --data-dir D --primary-host NEW --replace --then stop`,
  then `heliosdb-nano start --data-dir D --replication-role standby --primary-host NEW`
  to run through the node's service manager, with its usual ports. The named
  `recover` finishes the switchover whatever its plan picks: the rewind in
  place, or — when most of the store differs (a small store, a long divergence)
  — a full copy, which `--replace` swaps in, moving the old directory aside to
  `D.replaced-<UTC>` (never deleted). `--then stop` is why it is copied safely:
  by default `recover` goes on to run the node in its own process, which from
  an operator's shell would be a server on default ports, outside the service
  manager;
- the rewind fails after it converted the directory (anything of the
  conversion shows — its record, the node-local family it creates first, a
  removed primary record): the process exits with code 2; every start refuses
  the directory naming the `recover` that finishes it. A rewind that stops
  before any of that reopens the store fenced (RocksDB's WAL archive kept: the
  rewind opens the store with the primary's own options until its conversion
  is committed);
- a shutdown signal (SIGTERM) while the node is being demoted waits for the
  demotion to end, at most 300 s; one that has to cut it short says so at
  ERROR, naming the `recover` that finishes it, and the process exits non-zero.

Every command these messages print carries what reaches the new primary: the
replication token file and, for a pair that replicated over TLS,
`--primary-tls`, `--primary-ca` (and the client certificate and server name
when configured).

Every wait is bounded (the standby's answer — by the bound the request
carries — the fence, the new primary serving, each demotion step).

### Offline: what `heliosdb-nano promote` does

```bash
# The standby's process is stopped first; its config supplies the defaults.
heliosdb-nano stop --pid-file /srv/nano/standby.pid
heliosdb-nano promote --data-dir /srv/nano/standby --config /srv/nano/standby.toml
# promote: /srv/nano/standby is a stopped physical standby of history 6f1c… at epoch 1, sequence 41 207 (promotion 9d2e…)
# promote: fencing the primary at 10.0.0.5:5433 (epoch 1 → 2, this standby at sequence 41207)
# promote: the primary at 10.0.0.5:5433 is fenced by epoch 2 at its sequence 41 993
# promote: tailed the fenced primary from sequence 41207 through its final sequence 41993
# promote: recorded the promotion in /srv/nano/standby/NANO-PROMOTION.json
# promote: wrote epoch 2 into the store; the logical WAL's redo floor is 8 812 (it was 8 790; …); the node-local family is dropped
# promote: /srv/nano/standby carries the primary's identity of history 6f1c… (inherited, not a new one); …
# promote: /srv/nano/standby is the primary of history 6f1c… at epoch 2 (from 1; the old primary at
#   10.0.0.5:5433 was fenced at its sequence 41993 and everything through 41993 is here); start it with
#   heliosdb-nano start --replication-role primary --data-dir /srv/nano/standby
heliosdb-nano start --replication-role primary --data-dir /srv/nano/standby --config /srv/nano/primary.toml
```

1. **Classify.** The directory must be an installed physical standby (its
   marker and node-local family), stopped (a held RocksDB `LOCK` is refused:
   "the standby is running: stop it first"), without an interrupted
   fast-forward (finish it with `recover --from-primary`), and it must reopen
   as `start` would.
2. **Fence the old primary — after proving the tail.** As a receiver of the
   standby's history, epoch and cursor, `promote` connects to the primary's
   replication port (`--primary-host`, default `[replication] primary_host`;
   the token and TLS settings as `recover --from-primary` takes them), opens
   a resume session after the standby's cursor (the primary checks the
   standby's last write group is its own, see [The epoch on the
   wire](#the-epoch-on-the-wire)) and receives its first poll: the primary
   serves this standby, so the tail will work. Only then does it send
   `Fence { epoch + 1 }`, inside that session. The primary refuses every
   write from then on (SQLSTATE 25006, "write refused: this primary was
   fenced at … by epoch 2 …"), makes everything it committed durable,
   records the fence (`NANO-FENCED.json`), archives and seals its WAL through
   that point, and answers its final sequence. `promote` then tails it
   through that sequence, so nothing the old primary committed is lost. A
   primary that does not answer within `--fence-timeout` (default 30 s), or a
   tail that does not reach the final sequence within it, stops the promotion
   (exit 2) — unless `--force`. Once the fence was sent, a timeout or a lost
   connection says so: "the primary may already be fenced by this promotion:
   re-run `promote` with the same directory (it answers the same `Fenced`)".
   A primary that does not serve the standby's cursor (its WAL pruned past
   it, a diverged history) is not fenced: recover the standby first, or
   promote with `--force`. A primary already at a newer epoch, or already
   fenced by another promotion, stops it for good (exit 2): a primary of the
   new epoch exists; recover this standby from it instead. The fence names
   the promotion by a random identity `promote` keeps in the standby's
   node-local family — never the configured `node_id`, so two standbys that
   share a configuration cannot both be answered `Fenced`.
3. **Record.** `NANO-PROMOTION.json` is written whole (a temporary file,
   fsynced, then renamed without replacing) before the store changes. While
   it exists every open of the directory is refused — `start` in any role,
   `recover`, `resync`, `repl`, the embedded API: "promotion interrupted:
   finish it with `heliosdb-nano promote --data-dir DIR`". Running `promote`
   again finishes it from where it stopped; every step checks before it acts.
   A record that cannot be read, on a store the conversion has not touched
   yet, is discarded with a WARNING and the promotion starts again.
4. **Convert.** `repl:epoch` (the new epoch, the epoch it came from, when, by
   which promotion, whether the old primary was fenced and at which sequence) is
   written as the first write of the new epoch; in the same write the logical
   WAL's redo floor is raised to its head, so the first open as a primary
   replays none of the old primary's logical entries and reuses no LSN; the
   node-local family (cursor, fast-forward marks) is dropped.
5. **Identity.** `NANO-PRIMARY-HISTORY.json` names the inherited history; the
   physical marker and manifest are removed.
6. The record is removed and the summary printed. `--then start` starts the
   node as a primary right away (arguments after `--` go to `start`).

`--force` is an operator's attestation that the old primary is down or
isolated. It does not skip the fence: a primary that answers is fenced all
the same. It decides what happens when the fence cannot be had (no answer
within `--fence-timeout`) or the tail cannot reach the final sequence: the
promotion goes on, says `WARNING: … writes committed on it after sequence C
are lost`, and records `fenced = false` in `repl:epoch`. `--no-fence` (which
implies `--force`) never contacts the old primary at all — for a rehearsal on
a cloned standby directory; a running old primary is then NOT fenced. Fencing
a node that cannot be reached is the operator's job (STONITH: power it off,
cut its network, revoke its storage); nothing in HeliosDB can make an
unreachable node stop.

A fence drains RocksDB calls, not statements: a multi-statement transaction
or a long statement whose first writes landed before the fence and whose next
write was refused reports SQLSTATE 25006, exactly as a crash at that moment
would end it; the writes it made before the fence are inside the final
sequence, and therefore on the new primary.

### The epoch on the wire

A standby that holds data announces its store's epoch in every `Hello`; a
fresh one holds none and takes its primary's with its copy. Both ends compare:

| what meets what | result |
|---|---|
| a receiver BEHIND the source's epoch | `EpochStale` (needs recovery): a standby of the old primary pointed at the new one — `recover --from-primary` fast-forwards it (same history: route 2) |
| a receiver AHEAD of the source's epoch | the source is a superseded primary: it **fences itself** on the spot (read-only, `NANO-FENCED.json`, `state = fenced`) and refuses `SourceStale`; the receiver stays `reconnecting` with that reason and retries, so correcting its `--primary-host` takes effect |
| a resuming receiver whose last write group is not the source's | `Diverged` (needs recovery): the same history and epoch, other writes under the same sequence numbers (two `--force` promotions to one epoch) — `recover --from-primary` re-cuts it (route 2) |

So an old primary that was NOT fenced (`promote --force`, a partition) stops
writing the moment any node of the new epoch reaches it. Until then two nodes
may accept writes; HeliosDB Proxy sends writes to the strictly highest
`timeline_id` and to neither on a tie.

A sequence number alone does not say which writes a standby holds: after a
promotion each primary numbers its own writes. So a resume carries the
standby's last applied write group — its first sequence and SHA-256, from its
cursor — and the source re-reads its own group ending at the cursor (from its
WAL or its archive) before it serves the session; a group no longer held is
`WalPruned` as before. This is protocol `NPHYS004`: an `NPHYS003` peer is
refused by version, so primary and standbys move to this release together.
A fence is accepted only from a standby of the same dataset that holds data,
and only for the epoch after its own.

### What the other nodes see

- **The fenced old primary** serves reads (its sessions opened before the
  fence are ended with FATAL `57P01` — pushed at the fence, so an idle pooled
  connection redials at once; a session mid-statement ends at its next
  statement; new ones are admitted read-only), answers `/ready` 503,
  `/health` `state = "fencing"`
  while the fence is under way and `"fenced"` once it is recorded,
  `heliosdb_require_ready()` SQLSTATE 55000, and tells clients it is
  read-only: `SHOW transaction_read_only` and `default_transaction_read_only`
  answer `on`, and the startup ParameterStatus carries
  `default_transaction_read_only=on` (`in_hot_standby` stays `off`: it is no
  standby), so libpq's `target_session_attrs=read-write` skips it. Its
  archiver archived and sealed its WAL through the final sequence and keeps
  running, idle. Its replication port keeps serving resume sessions but
  bootstraps nobody (a snapshot or fast-forward is refused
  `SourceNotServing`, "fenced: bootstrap from the new primary"). The fence
  is durable: restarted — as a primary, standalone, through `repl`, MCP or
  the embedded API, in any build — the directory opens fenced from its first
  second (reads served, every write refused). Started as a standby it is
  refused (exit 2, the rebuild command named). Rebuild it as a standby of the
  new primary: `heliosdb-nano recover --from-primary --primary-host NEW:PORT
  --replace --data-dir DIR` (a full copy; the old directory is kept as
  `DIR.replaced-<UTC>`). If the fence could not complete (the WAL fsync or
  the record write failed), the node stays `fencing` with "fence incomplete"
  in its reason and keeps refusing writes; no record was written, so only a
  restart of the node undoes it — re-run the promotion instead.
- **Standbys of the old primary** keep streaming from it while it is fenced.
  Pointed at the new primary they are refused `EpochStale` (`needs_recovery`,
  naming `recover --from-primary`); `recover --from-primary` re-cuts them at
  the new primary's checkpoint (route 2: only the leaves that differ travel)
  and they stream at the new epoch.
- **Archives.** The new primary archives under `<archive>/<history>/<epoch>/`;
  the previous epoch's segments stay beside them until the recovery window
  prunes them (`archive list` shows both). `recover --from-archive` reads one
  epoch: the standby's own; segments of another epoch of the same dataset are
  refused naming both epochs.

## Refusals and rebuild

A standby in `needs_recovery` names its reason in its log, in `/ready`, in the
view and in every `55000`. It never serves data from another history and never
continues over a hole. To bring it back:

1. Stop the standby.
2. Run `heliosdb-nano recover --from-primary --data-dir DIR --primary-host
   HOST:PORT` on its directory (see
   [Rebuilding from the primary](#rebuilding-from-the-primary-recover---from-primary)).
   It ships only what differs when it can. When only a full copy helps, it
   makes one beside the directory and swaps it in with `--replace`, keeping
   the old directory as `<DIR>.replaced-<UTC time>`; never remove marker files
   to get past a refusal.
3. Start the standby on the same directory (or pass `--then primary`).

A standby that only missed archived groups is recovered from them instead: the
primary fills its gap from its archive by itself when it can, and
`heliosdb-nano recover --from-archive` advances it from copied segments (see
[Recovering from archived WAL](#recovering-from-archived-wal)). Rebuilding by
hand still works: start the standby on a new, empty data directory (an absent
path, or an existing empty directory) and it bootstraps a fresh, verified copy;
keep the old directory until the new one is verified. An interrupted bootstrap
copy is never installed (the copy is verified and renamed into place only when
complete); it is resumed. The old standby's archive directory
(`<data dir>.archive`) belongs to the old directory: move it aside with it, or
give the new standby its own `--archive-dir`.

### Resuming an interrupted copy

A bootstrap copy (and `heliosdb-nano resync`) stages into one private sibling
of the data directory, `.nano-resync-<hash of the directory's name>`, and keeps
its progress there in `NANO-PHYSICAL-PARTIAL.json`: the snapshot, the
manifest's SHA-256, the dataset history, and per file its size, digest and the
bytes that are on disk and fsynced. The record is rewritten (temporary file,
rename, fsync) after every completed file and after at most 8 MiB inside a
file.

- **Within one run**, a transport error during the download reconnects with
  the usual backoff and continues where it was, instead of failing the copy.
- **After a restart** (a crash, a SIGKILL, a host reboot), the standby asks the
  primary for the snapshot its record names. The primary keeps a copy's
  checkpoint export **leased** for `[replication] snapshot_export_lease_secs`
  (default 3600) after the session that opened it ends, keyed by snapshot id,
  so it answers with the SAME manifest, and the standby continues: every file
  the record marks complete is hashed again (a mismatch is downloaded again),
  the file in progress is cut back to its recorded length, and the download
  goes on from there. The standby logs `resuming the download of snapshot …:
  N of M bytes already held and verified`.
- **Anything else starts over**, and the log says why
  (`the snapshot download is starting over …`): no record, another snapshot
  (the lease expired, or the primary restarted), another manifest, a record
  that cannot be read, a file whose size disagrees with it, or an unexpected
  file in the staging directory. The staging directory is deleted only when it
  carries this receiver's staging marker; anything else at that path is
  refused and left alone.
- Once every file is complete the record is removed, and the copy is verified
  and installed exactly as a fresh one (file census, per-file SHA-256, the
  checkpoint's sequence): an installed standby carries no extra file.

**What a lease costs.** A checkpoint is hard links to the primary's SST files:
a leased export pins their disk space (files compaction has since replaced are
not freed) until the lease ends. At most `snapshot_export_max_leases` (default
4) are kept, the oldest dropped first; an export a session still uses stays
until that session ends. A leased export is offered again only while the
primary's WAL still holds everything after its checkpoint, so a resumed copy
can continue streaming; otherwise the standby gets a fresh snapshot.

Before rebuilding, consider why it was refused:

- `WalPruned`: the standby was away longer than the primary keeps WAL AND
  archived WAL for it; the refusal names the missing range and where the
  archive and the WAL start. Segments covering the range (another standby's
  archive, a backup) recover it with `heliosdb-nano recover --from-archive`;
  without them, `recover --from-primary` fast-forwards it, shipping only the
  key ranges that changed. To survive longer outages, keep the primary's
  archive on and raise its `[replication.archive] recovery_window` (and the
  disk it may use).
- `HistoryMismatch`: the primary's endpoint now serves another dataset, for
  example a primary that was recreated. Decide which history to keep before
  rebuilding; see [recovering after a primary is recreated](offline-reseed.md)
  and the [history guard](replication-history-guard.md). `recover
  --from-primary --replace` replaces the directory with a copy of the
  primary's current history, keeping the old one beside it.
- `fast-forward from the primary interrupted`: a `recover --from-primary` was
  stopped part-way. Run the command the message names; nothing else may use
  the directory until it has finished.
- `AuthFailed`: the token files differ. Fix them and restart the standby; no
  rebuild is needed.
- `Version`: upgrade the older node. Both ends must run this release.

## Converting a 4.41.x logical standby

There is no compatibility with the 4.41.x logical standby. A 4.41.x standby's
data directory is refused with:

> this directory is a logical standby from 4.41.x; physical standbys are rebuilt
> once: start with a new, empty data directory (docs/guides/physical-standby.md)

Upgrade the primary, start it with a replication token so it serves its
replication port, then rebuild each standby once as above: start it on a new,
empty data directory. Keep the old directory until the new standby is verified,
then remove it. If you would rather move the data than copy the primary, export
it over the PostgreSQL wire (for example `COPY … TO STDOUT` and
`COPY … FROM STDIN` with psql) into a new node.

## Test pair

`scripts/regress/nano-physical-pair.sh` runs a primary and its physical standby on
loopback from a built binary, the pair HeliosDB Proxy's lab and the live probes
use:

```bash
scripts/regress/nano-physical-pair.sh --binary target/release/heliosdb-nano --dir /tmp/pair --start
scripts/regress/nano-physical-pair.sh --binary target/release/heliosdb-nano --dir /tmp/pair --load 1000
scripts/regress/nano-physical-pair.sh --binary target/release/heliosdb-nano --dir /tmp/pair --kill primary --restart primary
scripts/regress/nano-physical-pair.sh --binary target/release/heliosdb-nano --dir /tmp/pair --stop
```

- Ports: primary PostgreSQL 127.0.0.1:27721, its replication port 27741, standby
  PostgreSQL 27722, HTTP 27751 (primary) and 27752 (standby). Both use trust
  authentication.
- Actions: `--start`, `--load N` (N single-row inserts per second, printing the
  measured ops/s), `--kill`, `--pause` and `--resume` `primary|standby`
  (SIGKILL, SIGSTOP, SIGCONT; a paused standby holds up synchronous commits),
  `--restart primary|standby|both`, `--stop`, `--status`.
- Options: `--sync-mode`, `--min-acks`, `--sync-timeout-ms`,
  `--sync-timeout-action` (the primary's `[replication]` keys),
  `--max-standby-lag`, `--timeout`, and `--tls`: a throwaway CA and server
  certificate are generated with `openssl` in the state directory and the pair
  replicates over TLS (remembered for that directory). The PostgreSQL ports are
  unchanged; TLS is on the replication port only.
- Every run ends with one JSON line: ports, pids, `ops_per_s`, the `/ready`
  status of each side, `standbys`, the number of standbys the primary's
  `/health` lists, `tls`, whether the standby's session is on TLS, and
  `archive`, the primary's archived segments and bytes (`{"segments":N,
  "bytes":N}`, from its `/health`).

The test suites are listed in the [HA testing guide](ha_testing.md).

## Limits of this release

- **Remote standbys need TLS.** Plaintext replication stays on loopback unless
  `--allow-insecure-replication-remote` (isolated development only). An
  authenticated tunnel that ends on loopback at both sides (for example
  `ssh -N -L 127.0.0.1:5433:127.0.0.1:5433 primary.example`) still works, with
  plaintext on loopback at each end.
- **Encryption keys.** A standby must be started with the same dataset key as
  its primary: it holds the primary's ciphertext verbatim.
  `ALTER SYSTEM ROTATE DATA KEY` on the primary reaches the standbys in the
  replication stream. `ALTER SYSTEM ROTATE KEY ENCRYPTION KEY` fails closed
  while it would strand a standby, from the store's own state: it is refused on
  a physical standby (its key is its primary's), and on a primary whose
  replication port serves (the refusal names the standbys attached; a standby
  that is away holds the key too). No standby can hold
  two keys, so the procedure is: re-key a primary that serves no standby, then
  rebuild each standby from it with the new key configured
  (`recover --from-primary --full --replace`).
- **Promotion is asked of the standby.** `SELECT pg_promote(true, N)` promotes
  a RUNNING standby, `heliosdb-nano promote` a STOPPED one (see [Promotion and
  the epoch](#promotion-and-the-epoch)); `SWITCHOVER TO` on the primary asks
  it of the standby over the replication session. A standby's data directory is otherwise never opened
  as a primary or standalone database. Writes are never routed through a
  standby: connect to the primary to write. Nano does not decide to fail over
  by itself: a promotion is asked (by an operator, or by HeliosDB Proxy's
  `[auto_promote]`), and fencing an unreachable old primary (STONITH) is the
  operator's job. An archive-only standby is promoted offline only.
- **A former primary is rewound, not copied.** `recover --from-primary` on a
  fenced (or superseded) old primary's directory rewinds it in place by
  fast-forward against the primary promoted over it; writes it committed
  after the promotion point — only possible when it was not fenced — are
  replaced (said as a WARNING). A full copy is taken only when the directory
  cannot be rewound (`--replace` then swaps it in).
- **`SWITCHOVER` is answered by the server's PostgreSQL session** on the
  primary, over the simple query protocol (not the embedded API or a
  prepared statement), for an administrator's session (the admin socket, or
  TLS as a superuser role with a password; 42501 otherwise). The primary must
  have no MySQL listener and no `--dump-on-shutdown` (a standby serves
  neither). The other standbys of the old primary are not re-pointed: each is
  rebuilt against the new primary (`recover --from-primary`, a fast-forward).
- **A standby promoted online serves health only over HTTP** until its next
  start (`/health`, `/ready`, `/version`); the REST/MCP surface is mounted at
  the start of a primary. `pg_terminate_backend(pid)` is not implemented yet.
- **Cascading is opt-in** (`[replication.physical] cascade = true`) and one
  level is what the tests cover; a downstream standby of a cascading standby
  that falls behind both the cascading standby's live WAL and its archive is
  refused like any other.
- **One primary per standby.**
- **A write group travels and is applied whole.** A statement or a
  transaction is one RocksDB write group on the primary, and it reaches each
  standby, the archive, a cascaded standby and `recover --from-archive` as one
  unit, applied as one batch, never split. So every node it passes through
  holds the largest write group the primary commits in memory, several times
  over while it moves it: the primary once per reader of its WAL (each
  standby session's poll copy, the archiver's poll copy) and again while the
  archiver encodes it (and seals it, with an encrypted archive); a standby
  twice (the received group, and the write batch it applies), plus the copy
  its own archive queues. Size memory for a few times the largest group (a
  single 1 000 000-row statement of ~900-byte rows is about a gigabyte). The poll
  limit (32 MiB on a serving standby; at most 256 MiB, `resync
  --poll-byte-limit`) only decides how many small write groups travel
  together: a larger one travels alone. A poll also stops after 65 536 write
  groups whatever their size, and the standby waits for a poll's first frame
  as long as the primary may take to collect it (its 120 s operation deadline
  plus the 30 s frame timeout), so a storm of tiny write groups (a bulk
  `INSERT … SELECT`) is served in polls that each answer within seconds, the
  standby asking again at once while it is behind. A serving standby holds
  one poll twice while it applies it — its frames, then its decoded run — so allow
  about 64 MiB for it on top of that. The bound is what one frame can say,
  4 GiB less 4 KiB of raw write group: a larger one cannot be replicated or
  archived. A standby that reaches it is refused with `GroupTooLarge`, naming
  the group's sequence and size, and goes to `needs_recovery` (recover it past
  the group with `recover --from-primary`); the primary's archiver turns off
  with that reason in `heliosdb_recovery_window`. Load bulk data in
  statements of tens of thousands of rows.
- **An incremental rebuild reads everything once.** `recover --from-primary`
  ships only the leaves that differ, but both sides digest their whole
  datasets to find them (no change-tracking map yet), and a change spread
  thinly over the keyspace touches many leaves: past `--full-copy-threshold`
  a full copy is made instead. A standby that only missed archived groups is
  recovered from them (gap fill, `recover --from-archive`). An interrupted
  copy resumes from its progress record while the primary still leases its
  snapshot; an interrupted fast-forward from its record.
- **Archived groups need a base.** Segments advance an installed standby; a
  standby is not built from segments alone. Build the base first —
  `recover --from-primary` on an empty directory, or a standby's first
  `start` — then advance it with segments.
- **A primary's close-time writes are archived at its next start.** The
  row-counter and index-snapshot writes a primary makes while it shuts down
  happen after its archiver stopped; its next start archives them from its WAL.
  A primary that was down longer than its WAL retention records them as an
  archive gap (`heliosdb_archive_gaps`), which a standby needing that range
  cannot be filled across.
- **The multi-container lab under `tests/docker` is still out of service**: it
  has not yet been brought up to date for remote physical standbys over TLS;
  see the [HA testing guide](ha_testing.md).
