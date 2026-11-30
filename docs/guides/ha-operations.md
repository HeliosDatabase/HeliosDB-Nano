# Online High-Availability Operations

HeliosDB Nano 5.0 supports online high-availability (HA) administration on running server nodes (`heliosdb-nano start`) without process restarts. Every HA operation has three equivalent spellings:

1. **SQL** over the local admin Unix-domain socket (`<data-dir>/.s.hdb.admin`) or a TLS-authenticated superuser session.
2. **CLI** (`heliosdb-nano ha <verb> -d <data-dir>`).
3. **REPL** (`heliosdb-nano repl -d <data-dir>`, using `\ha <verb>` or `\admin ha <verb>`).

Plain TCP and `trust` sessions are refused with SQLSTATE `42501` (`insufficient_privilege`). Calling online HA statements on an embedded `EmbeddedDatabase` without a server host returns SQLSTATE `55000` (`object_not_in_prerequisite_state`) explaining that online HA operations belong to a server process.

Full generated command table: [docs/reference/admin-commands.md](../reference/admin-commands.md).

---

## 1. Enabling Replication on a Running Standalone Node

A standalone server started with a persistent `--data-dir` and a replication token (`--replication-token-file` or `[replication] token_file`) can open its physical replication listener online without restarting:

```sql
-- Preflight (validates token file, TLS settings, and port availability; changes nothing)
ALTER REPLICATION CHECK SET ROLE PRIMARY;

-- Open the replication listener, start WAL archiving (if enabled), and persist <data-dir>.role.toml
ALTER REPLICATION SET ROLE PRIMARY;
```

CLI equivalents:

```bash
heliosdb-nano ha enable-check -d /var/lib/heliosdb/node1
heliosdb-nano ha enable -d /var/lib/heliosdb/node1 --yes
```

**WAL retention note:** Checkpoint-based standby bootstrap (`heliosdb-nano start --replication-role standby` or `recover --from-primary`) and live WAL streaming work immediately. Extended RocksDB WAL retention bounds (`wal_retention_secs`, `wal_retention_size_mb`) are immutable RocksDB `DBOptions` and take effect on the next server restart.

To stop accepting standbys and return to standalone mode (requires zero attached standbys):

```sql
ALTER REPLICATION CHECK SET ROLE STANDALONE;
ALTER REPLICATION SET ROLE STANDALONE;
```

Both transitions write `<data-dir>.role.toml` beside the data directory so restarts preserve the active role.

---

## 2. Attaching, Removing, Refusing, and Re-Admitting Standbys

New physical standbys attach to a running primary with zero primary downtime: start the standby with `--replication-role standby --primary-host <host:port> --replication-token-file <path>`, and it automatically bootstraps a leased checkpoint and switches to live WAL streaming.

Inspect attached standbys:

```bash
heliosdb-nano ha standbys -d /var/lib/heliosdb/primary
```

```sql
SELECT node_id, address, state, sync_mode, applied_lsn, durable_lsn, lag_bytes
FROM pg_replication_standbys;
```

Retire or block a standby online:

```sql
-- Check quorum impact before removing a standby
ALTER REPLICATION CHECK REMOVE STANDBY '11111111-1111-4111-8111-111111111111';

-- Disconnect active wire sessions and remove the standby from the registry
-- (Refused under sync/semi-sync if remaining streaming standbys drop below min_acks, unless FORCE)
ALTER REPLICATION REMOVE STANDBY '11111111-1111-4111-8111-111111111111';

-- Block future replication handshakes (persisted in <data-dir>.refused-standbys.json)
ALTER REPLICATION REFUSE STANDBY '11111111-1111-4111-8111-111111111111';

-- Re-admit a previously refused standby
ALTER REPLICATION ADMIT STANDBY '11111111-1111-4111-8111-111111111111';
```

---

## 3. Changing Replication Sync Mode and Lag Thresholds Online

Six `[replication]` parameters have `sighup` reload context (`SELECT name, setting, context FROM pg_settings WHERE name LIKE 'replication.%'`):

| Parameter | Allowed Values | Applies To |
|-----------|----------------|------------|
| `replication.sync_mode` | `async`, `semi-sync`, `sync` | Primary & standby |
| `replication.min_acks` | Integer `>= 1` | Primary |
| `replication.sync_timeout_ms` | Integer `>= 1` | Primary |
| `replication.sync_timeout_action` | `warn`, `error`, `async_fallback` | Primary |
| `replication.max_standby_lag` | Duration (`30s`, `5000ms`, `2m`) | Primary & standby (`/ready` threshold) |
| `replication.on_unrecoverable` | `stay-up`, `exit` | Standby |

You can change them either via `ALTER SYSTEM SET` + `SELECT pg_reload_conf()` or in one atomic, quorum-checked step with `ALTER REPLICATION SET` (which also persists to `heliosdb.auto.conf`):

```sql
ALTER REPLICATION CHECK SET sync_mode = 'semi-sync';
ALTER REPLICATION SET sync_mode = 'semi-sync';
ALTER REPLICATION SET min_acks = 2;
ALTER REPLICATION SET max_standby_lag = '15s';
```

In-flight commits finish under the rule they started with; new commits immediately observe the updated quorum rule. Tightening (`async` -> `semi-sync`/`sync` or raising `min_acks` above currently streaming standbys) is refused unless `FORCE` is specified.

---

## 4. Planned Switchover (`SWITCHOVER TO`)

On a healthy pair where the standby is streaming within `max_standby_lag`, run a single coordinated zero-data-loss role swap from the primary:

```sql
SWITCHOVER CHECK TO '<standby-node-id>';
SWITCHOVER TO '<standby-node-id>';
```

 CLI equivalent:

```bash
heliosdb-nano ha switchover-check <standby-node-id> -d /var/lib/heliosdb/primary
heliosdb-nano ha switchover <standby-node-id> -d /var/lib/heliosdb/primary --yes
```

The target standby promotes itself to `epoch + 1` and fences the old primary; the old primary then rewinds in-process and reopens as a streaming standby of the new primary.

---

## 5. Proxy-Coordinated Failover (`FENCE`, `pg_promote`, `DEMOTE`, `UNFENCE`)

External orchestrators such as HeliosProxy drive unplanned failovers and maintenance windows using explicit primitives:

### Step 1: Fence the old primary (`FENCE`)

```sql
FENCE CHECK;
FENCE; -- returns (epoch, final_sequence, fenced_at)
```

- Immediately closes `WriteGate` (subsequent writes fail with SQLSTATE `25006`; `SELECT heliosdb_require_ready()` fails with `55000`; `/ready` returns HTTP `503`; reads continue).
- Terminates pre-fence client sessions with `FATAL 57P01` while keeping the `FENCE` caller's admin session open read-only.
- Flushes the RocksDB WAL, seals the active WAL archive segment through `final_sequence`, and writes `NANO-OPERATOR-FENCE.json` (honoured across restarts).
- Operator `FENCE` does **not** bump the node's replication epoch, so a standby's subsequent `SELECT pg_promote(true, 60)` cleanly fences at `epoch + 1` and supersedes `NANO-OPERATOR-FENCE.json` with `NANO-FENCED.json`.

### Step 2: Promote the chosen standby

```sql
SELECT pg_promote(true, 60);
```

Or via CLI (automatically routed over the running standby's admin socket):

```bash
heliosdb-nano promote --data-dir /var/lib/heliosdb/standby_a
```

### Step 3: Re-point sibling standbys (`SET PRIMARY`)

Other standbys that were following the old primary can re-point to the newly promoted primary online without restarting:

```sql
ALTER REPLICATION CHECK SET PRIMARY '10.0.0.12:5433';
ALTER REPLICATION SET PRIMARY '10.0.0.12:5433';
```

The standby verifies matching dataset history, runs an in-place fast-forward delta sync to adopt the new epoch, updates `<data-dir>.role.toml`, and resumes live streaming. Diverged histories are refused with the exact `heliosdb-nano recover --from-primary --replace` command needed to rebuild offline.

### Step 4: Demote the old primary (`DEMOTE TO`) or lift a maintenance fence (`UNFENCE`)

Once the old primary is reachable again after a failover, transition it in-process into a standby of the new primary:

```sql
DEMOTE CHECK TO '10.0.0.12:5433';
DEMOTE TO '10.0.0.12:5433';
```

If `FENCE` was used for a maintenance window and **no** standby was promoted (`NANO-FENCED.json` is absent, epoch matches, and all standbys attached at fence time are connected), resume writes with:

```sql
UNFENCE CHECK;
UNFENCE; -- use UNFENCE FORCE only if a missing standby was verified not promoted (split-brain risk)
```

---

## 6. Running-Node vs Offline CLI Subcommands

When the target `--data-dir` has a listening admin socket, operational CLI subcommands route through the running server automatically instead of failing on the RocksDB `LOCK` file:

| Command | Running Node Behavior | Stopped Node Behavior |
|---------|-----------------------|-----------------------|
| `heliosdb-nano promote --data-dir <dir>` | Runs `SELECT pg_promote(true, <fence_timeout>)` over admin socket | Runs offline promotion |
| `heliosdb-nano archive list\|verify\|gaps` | Queries live server catalog/archive over admin socket | Scans archive directory offline |
| `heliosdb-nano archive prune` | Prunes under the running archiver's catalog lock (respecting connected standbys) | Acquires `archiver.lock` and prunes offline |
| `heliosdb-nano standby verify --data-dir <dir>` | Pauses receiver between polls, tails to primary cut, verifies leaf SHA-256 digests, and resumes streaming | Opens stopped standby exclusively, verifies, and closes |
| `heliosdb-nano recover` | **Offline-only** — refuses with clear instructions to stop the node first (or use `SET PRIMARY` online) | Runs tail / fast-forward / full-copy recovery ladder |
