---
name: heliosdb-nano-verb-map
description: Full A→Z catalogue of every verb (CLI flag, REPL meta-command, public Rust API method, MCP tool, SQL statement) exposed by HeliosDB-Nano. Use this as a lookup index when you remember the operation name but not which surface or skill exposes it.
type: reference
---

# HeliosDB-Nano — Full Verb Catalogue

Source of truth: `src/main.rs`, `src/repl/commands.rs`, `src/lib.rs`, `src/mcp/tools.rs`, `Cargo.toml`. Each entry below names the surface + the skill where the recipe lives.

## CLI subcommands (`heliosdb-nano <subcmd>`)

| Subcommand | Purpose | Skill |
|------------|---------|-------|
| `start` | Launch server (PG/MySQL wires + HTTP health) | `heliosdb-nano-server` |
| `stop [--pid-file f] [--data-dir d] [--timeout SECS] [--no-wait] [--force] [--json]` | Signal a verified server and wait for its clean shutdown (default 330 s; left alone after the timeout unless `--force`); exit 0 stopped, 1 failed/still shutting down, 3 not running, 4 stale PID file | `heliosdb-nano-server` |
| `config check [--config f] [--strict] [--json]` | Validate a config file without starting a server: unknown sections and keys, keys no code reads, validation errors; prints the configuration with secrets redacted; exit 0 / 1 error / 2 warnings under `--strict` | `heliosdb-nano-server` |
| `status [--pid-file f] [--data-dir d] [--json]` | Check daemon status (exit 0 running, 3 not running, 4 stale PID file); with `--data-dir` (spec P5.1) also the directory's replication role, epoch, and a fence or interrupted promotion it carries (read-only, the node may run) | `heliosdb-nano-server` |
| `init` | Create empty data directory | `heliosdb-nano-install` |
| `repl` | Interactive shell (embedded mode) | `heliosdb-nano-connect` |
| `dump` | Backup to file (zstd/gzip/brotli/none) | `heliosdb-nano-backup` |
| `restore` | Restore from backup file | `heliosdb-nano-backup` |
| `code-graph hook` | Git-hook source indexer (`code-graph` feature) | `heliosdb-nano-code-graph` |
| `resync` | Offline physical receiver: copies (and follows, unless `--once`) a primary's `--replication-port` into an absent dir; never serves SQL | `heliosdb-nano-server` |
| `archive list [--json]` | Offline: one line per archived WAL segment (`available` / `corrupt`, history/epoch, sequences, bytes, observed times) of `--archive-dir` (default `<--data-dir>.archive`, or `--config`'s `[replication.archive] dir`) | `heliosdb-nano-server` |
| `archive verify [--deep] [--key-file f] [--keep-going]` | Offline: header + footer of every segment; `--deep` re-hashes files and decodes every frame (dataset key for an encrypted dataset); exit 1 naming the first failing file | `heliosdb-nano-server` |
| `archive gaps [--from SEQ]` | Offline: sequence intervals the archive lacks, and why | `heliosdb-nano-server` |
| `archive prune [--dry-run] [--recovery-window d] [--max-bytes s] [--disk-reserve r]` | Offline: apply the retention policy; refused while a node archives into the directory | `heliosdb-nano-server` |
| `recover --data-dir d --from-archive SEGDIR… [--through SEQ] [--then primary\|stop] [--primary-host hp] [--config f] [-- <start args>]` | Offline (spec P3.2; Oracle `RECOVER STANDBY DATABASE`): advance a STOPPED physical standby from copied archived segments — every segment verified deep before anything is applied, applied through the live standby's apply path; exit 2 naming the archive gap; refused on a running node's dir, an empty dir, a primary's; `--then primary` goes on as `start` | `heliosdb-nano-server` |
| `recover --data-dir d --from-primary --primary-host hp [--replication-token-file f] [--primary-tls …] [--full\|--no-full-copy] [--full-copy-threshold PCT] [--leaf-bytes SIZE] [--replace] [--stage-dir d] [--then primary\|stop] [--config f] [-- <start args>]` | Offline (spec P4.1; Oracle `RECOVER STANDBY DATABASE FROM SERVICE`): the cheapest safe route for a STOPPED standby — nothing when the primary still serves it; an incremental fast-forward shipping only the differing key-range leaves (SST files, range-delete + ingest, crash-resumable, stage re-cut at the primary's cut); else a full copy (`<d>.recover-full`, swapped in with `--replace`, old dir kept as `<d>.replaced-<UTC>`); an absent or empty dir gets the primary's snapshot. Exit 3 = full copy needed, not applied (`--no-full-copy`, or an occupied dir without `--replace`). `--from-archive` / `--from-primary`: exactly one. Spec P5.1: a standby of an older epoch of the same history is fast-forwarded to the promoted primary; a fenced (or unfenced) primary's directory of the same history is rebuilt by a full copy with `--replace`. Spec R3a: such a directory is now REWOUND in place by fast-forward against the primary promoted over it (Oracle `REINSTATE DATABASE`, PostgreSQL `pg_rewind`): only the differing leaves travel; refused for another history or a source at its own (`--full --replace` instead) or a lower epoch; killed part-way = re-run | `heliosdb-nano-server` |
| `standby verify --data-dir d [--against hp] [--replication-token-file f] [--primary-tls …] [--leaf-bytes SIZE] [--json] [--config f]` | Offline (spec R1 §1; plan "Verification" §3): prove a STOPPED physical standby byte-identical to its primary — the primary pins a snapshot at its sequence P and sends its leaf digests (nothing shipped, the primary not modified), the standby is brought to exactly P by the tail a start would apply (refused, naming `recover --from-primary`, when the primary no longer serves it), then both sides' leaves are compared; node-local state excluded. Exit 0 = "identical at sequence P", 1 = differing key ranges listed with both digests, 2 = not verified (running standby, no standby, interrupted fast-forward/promotion, tail not served, transport) | `heliosdb-nano-server` |
| `promote --data-dir d [--config f] [--primary-host hp] [--replication-token-file f] [--primary-tls …] [--fence-timeout SECS] [--force] [--no-fence] [--then start\|stop] [-- <start args>]` | Offline (spec P5.1; Oracle `SWITCHOVER` / `FAILOVER TO`; a RUNNING standby is promoted with `SELECT pg_promote(true, N)` instead, see the SQL surface): make a STOPPED physical standby the primary at the next epoch of the SAME history — proves the tail (resume + first poll), fences the old primary over its replication port (it refuses writes from then on, `NANO-FENCED.json`; its directory opens fenced from then on), tails it through its final sequence, writes `repl:epoch`, converts the store, writes `NANO-PRIMARY-HISTORY.json`; `--force` = promote even when the old primary cannot be fenced or tailed (a primary that answers is still fenced; writes past the standby lost); `--no-fence` = never contact it (rehearsal on a cloned dir, implies `--force`); crash-resumable (`NANO-PROMOTION.json`: every open of the dir refuses until a re-run finishes); exit 2 = refused (running standby, no standby, interrupted fast-forward, primary already superseded/fenced by another promotion, unanswered fence without `--force`), 1 = failed (names the re-run) | `heliosdb-nano-server` |

## CLI flags (`heliosdb-nano start …`)

| Flag | Default | Purpose | Skill |
|------|---------|---------|-------|
| `--data-dir <p>` | — | File-backed data directory | `heliosdb-nano-install`, `-server` |
| `--memory` | false | In-memory mode (no persistence) | `heliosdb-nano-install`, `-server` |
| `--port <n>` | `5432` | PG-wire TCP port | `heliosdb-nano-server` |
| `--listen <addr>` | `127.0.0.1` | TCP bind address | `heliosdb-nano-server` |
| `--config <f>` | — | TOML config file | `heliosdb-nano-server` |
| `--daemon` | false | Run in background | `heliosdb-nano-server` |
| `--pid-file <p>` | `./heliosdb.pid` | Daemon PID file | `heliosdb-nano-server` |
| `--dump-on-shutdown` | false | Persist `--memory` DB on shutdown | `heliosdb-nano-backup` |
| `--dump-schedule <cron>` | — | Periodic background dump | `heliosdb-nano-backup` |
| `--tls-cert <f>` / `--tls-key <f>` | — | TLS in transit (PEM) | `heliosdb-nano-server` |
| `--auth <mode>` | `trust` | `trust\|password\|md5\|scram-sha-256` | `heliosdb-nano-server` |
| `--password <s>` | — | Admin password seed (non-trust) | `heliosdb-nano-server` |
| `--replication-role <r>` | `standalone` | `standalone\|primary\|standby` (standby = read-only physical replica) | `heliosdb-nano-server` |
| `--replication-port <n>` | `5433` | THE replication port (`NPHYS004`) a primary serves its standbys on — bootstrap copy, physical WAL, heartbeats/ACKs on one connection; binds `--listen`'s address with `--replication-tls`, else loopback; on a standby only with `[replication.physical] cascade = true` (it then serves downstream standbys) | `heliosdb-nano-server` |
| `--primary-host <hp>` | — | Standby: the primary's `--replication-port` (or a cascading standby's); a non-loopback one is reached over TLS (`--primary-tls`, the default there) | `heliosdb-nano-server` |
| `--source primary\|archive` / `--archive-source <d>` (repeatable) | `primary` | Standby (spec P3.2): `archive` = archive-only standby applying the segments that appear in the directories, no replication connection (Oracle managed recovery from archived logs) | `heliosdb-nano-server` |
| `--replication-tls` / `--replication-tls-cert <f>` / `--replication-tls-key <f>` / `--replication-tls-ca <f>` | off | Primary: TLS on the replication port (cert/key default to `--tls-cert`/`--tls-key`); `-ca` = mutual TLS; token still required | `heliosdb-nano-server` |
| `--primary-tls[=BOOL]` / `--primary-ca <f>` / `--primary-server-name <n>` / `--primary-client-cert <f>` / `--primary-client-key <f>` | TLS on for a remote primary | Standby: TLS to the primary, its CA (default: system trust store), the name to verify, the mutual-TLS client certificate | `heliosdb-nano-server` |
| `--allow-insecure-replication-remote` | off | Plaintext replication over a non-loopback network (dev only; INSECURE warning) | `heliosdb-nano-server` |
| `--snapshot-export-lease-secs <n>` / `--snapshot-export-max-leases <n>` | `3600` / `4` | Primary: how long an interrupted bootstrap copy can resume the same snapshot | `heliosdb-nano-server` |
| `--replication-token-file <f>` | — | Owner-only 32-byte token; same file on primary and standbys; required for a primary to serve its replication port | `heliosdb-nano-server` |
| `--archive[=BOOL]` / `--archive-dir <d>` | on / `<data dir>.archive` | Archived WAL (spec P3.1): a primary serving its replication port and every standby seal each write group into `.hseg` segments beside the data dir | `heliosdb-nano-server` |
| `--archive-segment-max-bytes <s>` / `--archive-segment-max-secs <n>` / `--archive-poll-ms <n>` / `--archive-fsync-bytes <s>` | `64MiB` / `300` / `1000` / `8MiB` | Segment roll by size and age; primary WAL poll cadence; fsync cadence | `heliosdb-nano-server` |
| `--archive-recovery-window <d>` / `--archive-max-bytes <s>` / `--archive-disk-reserve <r>` / `--archive-prune-interval-secs <n>` | `7d` / `unlimited` / `10%` / `60` | The recovery window and its bounds; pruning inside the window shortens it (WARN), never stalls writes | `heliosdb-nano-server` |
| `--fence-timeout <secs>` / `--force` / `--no-fence` (on `promote`) | `30` / off / off | `promote` (spec P5.1): how long the old primary may take to answer the fence, and separately the tail through its final sequence / promote even when it cannot be fenced or tailed (an attestation that it is down or isolated; a primary that answers is still fenced; writes it committed past the standby are lost) / never contact it (implies `--force`; a rehearsal on a cloned directory) | `heliosdb-nano-server` |
| `--full` / `--no-full-copy` / `--full-copy-threshold <pct>` / `--leaf-bytes <size>` / `--replace` / `--stage-dir <d>` | off / off / `50` / `4MiB` (64KiB..=256MiB) / off / `<data dir>.recover-stage` | `recover --from-primary` (spec P4.1): force a full copy / never make one (exit 3 with the estimate) / the share of the primary's bytes in differing leaves above which a full copy is made / the leaf size both sides digest in / let a full copy replace an occupied data dir (old one kept as `.replaced-<UTC>`) / where leaf files wait to be ingested (outside the data dir) | `heliosdb-nano-server` |
| `--physical-replication=false` | on for a primary with a token | Turn the primary's replication port off | `heliosdb-nano-server` |
| `--replication-startup-timeout-secs <n>` | `30` | Standby: wait for streaming before listeners open (not ready) | `heliosdb-nano-server` |
| `--standby-hosts <list>` | — | Informational only (a primary dials nobody) | `heliosdb-nano-server` |
| `--sync-mode <m>` | `async` | Primary: what a commit waits for — `async`, `semi-sync` (durable on `min_acks` standbys), `sync` (applied on them) | `heliosdb-nano-server` |
| `--http-port <n>` | `8080` | `/health` endpoint port | `heliosdb-nano-observability` |
| `--node-id <uuid>` | auto | Cluster node identifier | `heliosdb-nano-server` |
| `--mysql` | false | Enable MySQL-wire listener | `heliosdb-nano-connect`, `-server` |
| `--mysql-listen <addr>` | `127.0.0.1:3306` | MySQL TCP bind | `heliosdb-nano-connect`, `-server` |
| `--mysql-socket <p>` | — | MySQL Unix socket (PHP/WP) | `heliosdb-nano-connect` |
| `--pg-socket-dir <d>` | — | PG Unix socket dir (`<d>/.s.PGSQL.<port>`) | `heliosdb-nano-connect` |

## REPL meta-commands

| Command | Purpose | Skill |
|---------|---------|-------|
| `\q`, `\quit`, `\exit` | Exit REPL | `heliosdb-nano-connect` |
| `\h`, `\help`, `\?` | Help | `heliosdb-nano-connect` |
| `\d` | List tables | `heliosdb-nano-schema` |
| `\d <table>` | Describe table | `heliosdb-nano-schema` |
| `\dt` | List tables (detail) | `heliosdb-nano-schema` |
| `\dS [view]` | List/describe system views | `heliosdb-nano-schema` |
| `\dmv [view]` | List/describe materialized views | `heliosdb-nano-schema` |
| `\timing` | Toggle query timing | `heliosdb-nano-query` |
| `\branches` | List database branches | `heliosdb-nano-branches` |
| `\use <branch>` | Switch active branch | `heliosdb-nano-branches` |
| `\show branch` | Show current branch ID | `heliosdb-nano-branches` |
| `\snapshots` | List time-travel snapshots | `heliosdb-nano-time-travel` |
| `\show lsn` | Toggle LSN display | `heliosdb-nano-time-travel` |
| `\compression [t]` | Compression statistics | `heliosdb-nano-observability` |
| `\set [var] [val]` | Show/set REPL variables | `heliosdb-nano-server` |
| `\server [start\|stop\|status]` | Server-mode control | `heliosdb-nano-server` |
| `\ssl [status]` | TLS status | `heliosdb-nano-server` |
| `\user [list\|add\|remove]` | User management | `heliosdb-nano-server` |
| `\password <user>` | Change password | `heliosdb-nano-server` |
| `\config [reload]` | Show/reload config | `heliosdb-nano-server` |
| `\optimize <t>` | Optimization hints | `heliosdb-nano-observability` |
| `\indexes <t>` | Index recommendations | `heliosdb-nano-observability` |
| `\stats` | Database statistics | `heliosdb-nano-observability` |
| `\dump [file]` | SQL-level export | `heliosdb-nano-backup` |
| `\ai templates\|template <n>\|infer\|generate <d>\|optimize <t>` | AI schema inference | `heliosdb-nano-schema` |
| `\tenants`, `\tenant …` | Multi-tenancy | (advanced — `\help` in REPL) |

## Public library API (`EmbeddedDatabase`)

| Method | Purpose | Skill |
|--------|---------|-------|
| `new(path)` | Open file-backed DB | `heliosdb-nano-connect` |
| `new_in_memory()` | Open in-memory DB | `heliosdb-nano-connect` |
| `with_config(cfg)` | Open with custom config | `heliosdb-nano-connect` |
| `execute(sql)` | Execute, return row count | `heliosdb-nano-query` |
| `execute_params(sql, &[…])` | Parameterized execute | `heliosdb-nano-query` |
| `execute_returning(sql)` | Execute + result set | `heliosdb-nano-query` |
| `execute_params_returning(sql, &[…])` | Parameterized + result set | `heliosdb-nano-query` |
| `execute_batch(sqls)` | Multi-statement batch | `heliosdb-nano-query` |
| `query(sql, &[…])` | Read tuples | `heliosdb-nano-query` |
| `query_with_columns(sql)` | Tuples + column names | `heliosdb-nano-query` |
| `begin_transaction()` | Start RAII transaction | `heliosdb-nano-transactions` |
| `begin()` / `commit()` / `rollback()` | Simple txn API | `heliosdb-nano-transactions` |
| `in_transaction()` | Check active txn | `heliosdb-nano-transactions` |
| `create_branch(name)` | New branch | `heliosdb-nano-branches` |
| `switch_branch(name)` | Activate branch | `heliosdb-nano-branches` |
| `merge_branch(src)` | Merge `src` into the session's branch: its own changes, last-writer-wins | `heliosdb-nano-branches` |
| `drop_branch(name)` | Delete branch and its keys | `heliosdb-nano-branches` |
| `list_branches()` | Enumerate branches | `heliosdb-nano-branches` |
| `dump_full(path)` | Full backup | `heliosdb-nano-backup` |
| `restore_from_dump(path)` | Restore | `heliosdb-nano-backup` |
| `restore_tables(path, [t…])` | Partial restore | `heliosdb-nano-backup` |
| `register_grammar(name, lang)` | Register tree-sitter grammar | `heliosdb-nano-code-graph` |
| `code_index()` | Project-wide AST ingest | `heliosdb-nano-code-graph` |
| `lsp_definition/_references/_call_hierarchy/_hover` | LSP queries | `heliosdb-nano-code-graph` |
| `code_graph_merkle_refresh()` | Recompute content hashes | `heliosdb-nano-code-graph` |
| `graph_rag_search(q)` | Seed/expand/rerank search | `heliosdb-nano-graph-rag` |
| `graph_rag_link_exact/_vector` | Add typed graph links | `heliosdb-nano-graph-rag` |
| `graph_rag_ingest_{docs,pdf,office,audio,image,email,issues,qa}` | Domain ingest | `heliosdb-nano-graph-rag` |
| `insert_vectors(store, vecs)` | Bulk vector insert | `heliosdb-nano-vector` |
| `delete_vectors(store, ids)` | Vector delete | `heliosdb-nano-vector` |
| `delete_vector_store(name)` | Drop a vector store | `heliosdb-nano-vector` |

## SQL surface (highlights)

| Statement | Skill |
|-----------|-------|
| `CREATE / ALTER / DROP TABLE`, `CREATE INDEX`, `CREATE / DROP VIEW / MATERIALIZED VIEW` | `heliosdb-nano-schema` |
| `DROP INDEX` (supported from 4.21.0; a PK/UNIQUE/FK backing index is refused. Through 4.19.0 it was planned as `DROP TABLE`; 4.20.0 errored) | `heliosdb-nano-schema` |
| `CREATE / DROP TRIGGER` (registers + persists, but **trigger bodies never run** — see the skill) | `heliosdb-nano-schema` |
| `CREATE / DROP FUNCTION` (scalar calls work; `$`-sigil params in `LANGUAGE sql` bodies, bare names in PL/pgSQL, no set-returning/overloading — see the skill) | `heliosdb-nano-schema` |
| `CREATE PROCEDURE` / `CALL` (works — either language; a `LANGUAGE sql` body needs the `$` sigil, a PL/pgSQL body writes bare names) | `heliosdb-nano-schema` |
| `INSERT [OR REPLACE/IGNORE] / … ON CONFLICT … / … RETURNING` | `heliosdb-nano-query` |
| `UPDATE … RETURNING` / `DELETE … RETURNING` / `MERGE` | `heliosdb-nano-query` |
| `SELECT` (windows, CTEs, set ops) / `EXPLAIN [ANALYZE]` | `heliosdb-nano-query` |
| `BEGIN / COMMIT / ROLLBACK / SAVEPOINT … RELEASE / ROLLBACK TO` | `heliosdb-nano-transactions` |
| `CREATE DATABASE BRANCH … [FROM <p>] [AS OF NOW \| TIMESTAMP '…' \| TRANSACTION n \| SCN n]` (a fork: the parent's later writes do not show; a past anchor needs main as the parent, and is refused `0A000` before a `DROP COLUMN`, `RENAME COLUMN`, `SET STORAGE` or `RENAME TO` of a table or a `REFRESH` of a materialized view; views, materialized views and functions are shared by all branches) / `USE BRANCH` / `SET heliosdb.branch` / `MERGE BRANCH x INTO y` / `MERGE BRANCH x ABORT` / `DROP BRANCH` (reclaims its keys) | `heliosdb-nano-branches` |
| `SELECT … FROM t AS OF TIMESTAMP '…'` | `heliosdb-nano-time-travel` |
| `CREATE INDEX … USING HNSW` / `<->`, `<#>`, `<=>` operators | `heliosdb-nano-vector` |
| `PRAGMA <foreign_keys\|table_info\|journal_mode\|synchronous\|busy_timeout>` | `heliosdb-nano-migrate` |
| `SHOW ALL` / `SET <var> = …` | `heliosdb-nano-server` |
| `SELECT * FROM heliosdb_archived_wal` / `heliosdb_archive_gaps` / `heliosdb_recovery_window` (archived WAL catalog, gaps, recovery window) | `heliosdb-nano-server` |
| `SELECT pg_promote(wait boolean DEFAULT true, wait_seconds integer DEFAULT 60)` (spec P5.2; PostgreSQL's): ONLINE promotion of a RUNNING physical standby, in an administrator's session (its admin socket, or TLS + password as a superuser role; 42501 otherwise) — ends its sessions and waits for their statements (one outlasting `wait_seconds` aborts it, primary unfenced), then fences its primary through its replication session, epoch + 1, same history, reopened in-process as the primary; `t` once it serves (`f` when `wait_seconds` ran out, it goes on; `wait = false` → `t` at once); every session ended FATAL 57P01 (the caller after its answer); 55000 on a primary, on a standby not streaming, during a promotion, a replication port in use, plaintext where the pair replicates over TLS, through the embedded API; every abort says whether the old primary is fenced and names the next command; `[replication] promote_without_fence = "allow"\|"refuse"` (an UNREACHABLE primary only), `promote_fence_timeout` | `heliosdb-nano-server` |
| `SWITCHOVER TO '<standby>'` / `SWITCHOVER CHECK TO '<standby>'` (spec R3b; Oracle Data Guard `SWITCHOVER`): on the PRIMARY, in an administrator's session (simple query protocol) — CHECK answers one row per check (`check`, `ok`, `detail`) and changes nothing; TO asks the named standby (node id, replication address or alias) over its replication session to promote online (it fences this primary), then demotes this primary in-process into its physical standby (rewound by fast-forward), answers `new_primary`, `epoch`, `final_sequence`, `this_node`, `other_standbys`, and ends the session with FATAL 57P01; an administrator's session only (the node's admin socket, or TLS + password as a superuser role; 42501 otherwise); roles recorded in `<data dir>.role.toml`, bound to the directory (a missing/rebuilt directory or a contradicting `--replication-role` refuses the start); refusals 55000 | `heliosdb-nano-server` |

## MCP tools (`mcp-endpoint` feature, 17 tools)

| Tool | Skill |
|------|-------|
| `heliosdb_query`, `_schema`, `_list_tables`, `_create_table`, `_insert` | `heliosdb-nano-mcp` |
| `heliosdb_branch_{create,list,merge,drop}` | `heliosdb-nano-mcp` (+ `heliosdb-nano-branches`) |
| `heliosdb_search`, `_time_travel` | `heliosdb-nano-mcp` |
| `heliosdb_bm25_index`, `_hybrid_search` | `heliosdb-nano-mcp` (+ `heliosdb-nano-vector`) |
| `heliosdb_graph_{add_edge,traverse,path}` | `heliosdb-nano-mcp` (+ `heliosdb-nano-graph-rag`) |
| `heliosdb_embed_and_store` | `heliosdb-nano-mcp` (+ `heliosdb-nano-vector`) |

## Cargo features

See `_index/feature-matrix.md` (or `Cargo.toml:189-299`) for the full table mapping each feature to the skill that uses it.

## Configuration sources

| Source | Purpose | Skill |
|--------|---------|-------|
| `config.toml` (`[storage] [server] [encryption] [performance] [session] [locks] [materialized_views] [vector] [audit] [optimizer] [compression] [replication] [sync]`) | Runtime knobs | `heliosdb-nano-server` |
| `[replication] min_acks` | Standbys that must acknowledge a sync/semi-sync commit (default `1`, `1..=64`) | `heliosdb-nano-server` |
| `[replication] sync_timeout_ms` | How long a commit waits for its acknowledgements (default `10000`) | `heliosdb-nano-server` |
| `[replication] sync_timeout_action` | `warn` (default: commit with a WARN, then async until standbys catch up) \| `fail` (PG client gets SQLSTATE 25000 for a commit that IS durable on the primary) | `heliosdb-nano-server` |
| `[replication] max_standby_lag` / `on_unrecoverable` | Standby: how long it stays ready without its primary (default `30s`) / `stay-up` (default) or `exit` on a refusal | `heliosdb-nano-server` |
| `[replication] source` / `archive_source` | Standby (spec P3.2): `primary` (default) or `archive` — follow the segments that appear in the `archive_source` directories, no replication connection (`--source`, `--archive-source`) | `heliosdb-nano-server` |
| `[replication.physical] cascade` | Standby (spec P3.2): serve downstream standbys on its own `replication_port`, in the primary's history and sequence numbers (default `false`) | `heliosdb-nano-server` |
| HTTP `GET /ready` | 200 iff ready (a primary, or a standby streaming or reconnecting within `max_standby_lag`, or an archive-only standby whose cursor's segment is within it), else 503; body = replication block | `heliosdb-nano-server`, `-observability` |
| HTTP `GET /health` | Liveness + `replication` block; on a primary (and a cascading standby, which also says `cascade: true`) also `standbys` (node_id, applied/durable LSN, lag, last_seen, `source`: `wal`\|`archive`) | `heliosdb-nano-server`, `-observability` |
| Env `RUST_LOG` | Tracing level | `heliosdb-nano-observability` |
