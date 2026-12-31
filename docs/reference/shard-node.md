# Shard-Node Specification

HeliosDB-Nano 5.0 can run either as a standalone single-node database or as a **shard node** inside a multi-shard cluster routed by **HeliosProxy**.

A shard node owns a subset of the 16,384 canonical hash slots (`0..=16383`), enforces slot ownership and authority epochs on every read and write path, exposes live topology and capability metadata over PostgreSQL wire, MySQL wire, and HTTP `/ready`, moves slot ranges online over the `NSHRD001` transport without losing or duplicating rows, and optionally rebalances skewed slot ranges across peer primaries.

Cross-shard query routing, connection pooling, and multi-shard reference-table fan-out belong to HeliosProxy. Capabilities advertised by a node are additive across releases and are never redefined.

---

## 1. Cluster, Shard, and Node Identity

Every database directory tracks three distinct identifiers:

| Field | Persistence | Scope | Mutability |
|---|---|---|---|
| `cluster_id` | `shard:identity` (`KeyClass::ShardState`, replicated) | Shared by every primary and standby in the cluster | Set via `heliosdb-nano init --cluster-id <uuid>` or once on an unclustered node via `ALTER SYSTEM SET CLUSTER ID = '<uuid>'` |
| `shard_id` | `shard:identity` (`KeyClass::ShardState`, replicated) | Shared by one shard's primary and its physical standbys (`""` when unsharded) | Set via `heliosdb-nano init --shard-id <id>` or `ALTER SYSTEM SET SHARD ID = '<id>'`; cleared via `ALTER SYSTEM RESET SHARD ID` only when all 16,384 slots are `absent` |
| `node_id` | `NANO-NODE.json` (mode `0600`, excluded from physical checkpoints and standby bootstrap copies) | Unique to each physical server directory | Generated once at first open (or pinned via `[shard] node_id`) and preserved across restarts |

### `/ready` and `/health` JSON Payload

Both unauthenticated readiness endpoints include a top-level `identity` object:

```json
{
  "cluster_id": "5b1e4a00-1111-4222-8333-444455556666",
  "shard_id": "shard-a",
  "node_id": "c72e2b11-9a04-4d1c-8f00-123456789abc",
  "role": "primary",
  "authority_epoch": 1,
  "writable": true,
  "shard_map_version": 3
}
```

A sharded node (`shard_id != ""`) reports `writable: false` whenever it is a standby, fenced, read-only, has `shard_map_version == 0`, or has an unconfirmed map (`map_confirmed == false` following physical backup restoration).

### PostgreSQL `ParameterStatus` Frames

At connection startup on the PostgreSQL wire, every backend emits eight read-only `hdb_*` status parameters (also queryable via `SHOW` and `pg_settings`):

| Parameter | Startup | Re-emitted before `ReadyForQuery` on change | Description |
|---|---|---|---|
| `hdb_cluster_id` | Yes | No | Cluster UUID |
| `hdb_shard_id` | Yes | No | Shard identifier (`""` when unsharded) |
| `hdb_node_id` | Yes | No | Node UUID |
| `hdb_role` | Yes | **Yes** | `standalone`, `primary`, or `standby` |
| `hdb_authority_epoch` | Yes | **Yes** | Monotonic replication authority epoch |
| `hdb_writable` | Yes | **Yes** | `on` or `off` |
| `hdb_shard_map_version` | Yes | **Yes** | Current durable map version (`0` when unset) |
| `hdb_capabilities` | Yes | No | Comma-separated sorted capability tokens |

Whenever `hdb_role` or `hdb_writable` changes on an open PostgreSQL connection, `in_hot_standby` and `default_transaction_read_only` are re-emitted alongside the changed `hdb_*` frames before the next `ReadyForQuery`. Attempting `SET hdb_*` fails with SQLSTATE `55P02`.

---

## 2. Capabilities

Capabilities are published in sorted order in `hdb_shard_identity.capabilities` and `hdb_capabilities`:

| Token | Meaning |
|---|---|
| `shard_hash_v1` | Canonical `partition_hash_v1` encoding, XXH64 seed 0, 14-bit slot mask, and `hdb_shard_slot*` SQL functions |
| `shard_guard_v1` | Read/write slot enforcement, commit-time map re-verification, and `HD001` structured errors |
| `shard_pins_v1` | Session pins (`hdb.expected_shard_map_version`, `hdb.expected_authority_epoch`) and `HD002` |
| `reference_broadcast_v1` | Design B reference-table write guard (`hdb.reference_broadcast`), `hdb_table_digest`, `hdb_reference_expect`, and `HD003` |
| `causal_wait_v1` | `SELECT hdb_wait_for_position(pos_text, timeout_ms)` causal replay barrier |
| `mysql_shard_v1` | MySQL wire listener active with errno `5901`..`5903` and SQLSTATE `HD001`..`HD003` |
| `range_export_v1` | `[shard] move_listen` active and serving `NSHRD001` online slot-range exports |
| `tls_v1` | `[shard] move_tls_enabled = true` on the `NSHRD001` move listener |

---

## 3. Canonical Slot Hashing (`partition_hash_v1`)

Slot placement shares one byte-for-byte canonical encoding with declarative `PARTITION BY HASH`:

1. Encode each key column `i` in `SHARD KEY (c1, c2, ...)` declaration order as `[tag_i: u8][payload_i]`:
   - `Boolean`: tag `0x01`, `1` byte (`0x00` false, `0x01` true).
   - `Int2` / `Int4` / `Int8`: tag `0x02`, `8`-byte big-endian signed `i64` (integer widths hash identically: `7::int2`, `7::int4`, and `7::int8` produce identical bytes).
   - `Numeric`: tag `0x04`, `4`-byte big-endian byte length followed by normalized plain decimal ASCII (`0` for zero and `-0.00`; optional `-`; digits with minimal fractional digits after `.`, trailing fractional zeros stripped, no exponent; `NaN` and values outside precision 38 raise `22003`).
   - `Text` / `Varchar` / `Char`: tag `0x05`, `4`-byte big-endian UTF-8 byte length followed by UTF-8 bytes (`CHAR(n)` strips trailing ASCII spaces `0x20` first). Length prefixing guarantees `('a\0', 'b')` and `('a', '\0b')` never collide.
   - `Bytea`: tag `0x06`, `4`-byte big-endian length followed by raw bytes.
   - `Date`: tag `0x07`, `4`-byte big-endian signed days since `2000-01-01`.
   - `Time`: tag `0x08`, `8`-byte big-endian signed microseconds since `00:00:00`.
   - `Timestamp` / `TimestampTz`: tag `0x09`, `8`-byte big-endian signed UTC microseconds since `2000-01-01 00:00:00+00`.
   - `Uuid`: tag `0x0A`, `16` raw RFC 4122 bytes.
2. Compute `h = XXH64(encoded_bytes, seed = 0)`.
3. Compute `slot = (h & 0x3FFF) as u16` (`h mod 16384`, yielding `0..=16383`).

Floating-point (`REAL`, `DOUBLE PRECISION`), `JSON`/`JSONB`, arrays, vectors, and nullable columns are refused in `SHARD KEY` declarations (`0A000` / `42P16`).

Reference test vectors (46 single-column, numeric-equivalence, composite-delimiter, and error cases) live in `docs/reference/shard-node-vectors.json`.

### Built-in Hashing Functions

- `hdb_shard_slot('table_name', k1, ...)` -> `INT4` (`0..16383`), typed against the table's declared `SHARD KEY`.
- `hdb_shard_slot_for('type1,type2,...', k1, ...)` -> `INT4`, casting arguments to the named canonical types without requiring a table.
- `hdb_shard_key_bytes('type1,type2,...', k1, ...)` -> `BYTEA`, returning the exact canonical byte buffer fed to XXH64.

---

## 4. Table Sharding Classes & `SHARD KEY` DDL

On a sharded node every user table belongs to one of three classes (`hdb_shard_tables.class`):

1. **`sharded`**: Declared with `CREATE TABLE ... SHARD KEY (col1, ...)` or `ALTER TABLE t SET SHARD KEY (col1, ...)`.
   - Every shard key column must be `NOT NULL` and have a supported canonical type.
   - The table must declare a `PRIMARY KEY`, and every `PRIMARY KEY` and `UNIQUE` constraint on the table must be a superset of the shard key columns (`42P16`).
   - Foreign keys from a `sharded` child to a `sharded` parent require matching shard-key arity, column types, and co-located referencing columns (`0A000`); `sharded -> reference` is allowed; `reference -> sharded` and `local -> sharded` are refused.
   - Partitioned tables declare `SHARD KEY` on the partitioned root; all leaf partitions inherit it automatically.
2. **`reference`** (Design B default for unannotated user tables on a sharded node; explicit via `CREATE TABLE ... SHARD REFERENCE` or `ALTER TABLE t SET SHARD REFERENCE`):
   - Replicated identically on every shard by the broadcaster. Reads and local joins with sharded tables run freely; writes require `SET [LOCAL] hdb.reference_broadcast = on` (superuser only in 5.0) or fail with `HD003`.
3. **`local`**: Declared with `CREATE TABLE ... SHARD LOCAL` or `ALTER TABLE t SET SHARD LOCAL` (plus temporary and internal engine tables).
   - Node-private tables read and written locally without slot or broadcast checks and excluded from range moves.

---

## 5. The 16,384-Slot Ownership Map

Stored under `shard:map` (`KeyClass::ShardState`) and projected in memory into an immutable 16,384-byte lookup array behind `ShardMapHolder`:

| Slot State | Keyed Read | Unkeyed Scan | Client Write | Description |
|---|---|---|---|---|
| `absent` | `HD001` (`not_owned`) | Excluded | `HD001` (`not_owned`) | Owned by another shard or unassigned |
| `owned` | Served | Visible | Accepted | Normal active ownership |
| `importing` | `HD001` (`importing`) | Hidden | `HD001` (`importing`) | Target receiving an online `NSHRD001` move before commit |
| `exporting` | Served | Visible | Accepted (+ `shard:dirty:` logged) | Source streaming snapshot/deltas to target |
| `handover` | Served | Visible | `HD001` (`handover`) | Brief source freeze during `EXPORT ... FINALIZE` |
| `retained` | `HD001` (`not_owned`) | Hidden | `HD001` (`not_owned`) | Post-move source retention awaiting `DROP SHARD RANGE` |

### Administrative Map DDL

```sql
ALTER SHARD MAP SET VERSION <v> OWNED (0..=8191, 12288..=16383) [WITH RETAINED ROWS];
ALTER SHARD MAP SET VERSION <v> OWNED ALL;
ALTER SHARD MAP SET VERSION <v> OWNED ();
ALTER SHARD MAP SET VERSION <v> ASSIGN SLOTS 0..=4095 TO 'shard-a';
ALTER SHARD MAP SET VERSION <v> UNASSIGN SLOTS 4096..=8191;
ALTER SHARD MAP CONFIRM [VERSION <v>];
```

`version` must strictly increase (`55000`). Relinquishing `owned` slots transitions them to `retained` so existing rows remain recoverable until `DROP SHARD RANGE` runs. Restoring a physical backup marks `shard:map` unconfirmed (`confirmed = false`) until an administrator verifies topology with `ALTER SHARD MAP CONFIRM`.

---

## 6. Read/Write Enforcement & Commit Re-Verification

- **Unsharded fast path**: When `shard_id == ""`, statements check a single `AtomicBool` (`is_sharded == false`) and construct zero `ShardGuard` instances.
- **Writes**: `INSERT`, `UPDATE`, `DELETE`, `UPSERT`, `TRUNCATE`, `COPY FROM`, REST `/v1/branches/:branch/tables/:table/rows`, FK cascades, and `MERGE BRANCH` compute the slot of every written row (and both old and new slots when an `UPDATE` mutates a key column) and refuse non-writable slots with `HD001` before any durable effect.
- **Reads**: Equality and `IN` predicates covering all shard-key columns (up to 1,024 combinations) check `is_served()` up front and raise `HD001` on non-served slots. Unkeyed scans run locally over served slots, automatically injecting a hidden-row filter whenever `importing` or `retained` ranges exist unless a superuser sets `SET [LOCAL] hdb.allow_foreign_slots = on`.
- **Commit-time re-check**: Every transaction notes the generation and slot set of its sharded writes (and touched reference tables). Inside `Transaction::commit`, under a shared lock on `map_lock`, if the map generation advanced since the transaction's first sharded write, every touched slot is re-verified; if a slot ceased to be writable, `COMMIT` fails with `HD001` and rolls back cleanly.

---

## 7. Wire Errors (`HD001`, `HD002`, `HD003`) & Session Pins

| SQLSTATE | MySQL Errno | HTTP Status | Condition | PostgreSQL `DETAIL` Grammar | Field `t` |
|---|---|---|---|---|---|
| `HD001` | `5901` | `421 Misdirected Request` | Slot not owned, importing, in handover freeze, map unset, or map unconfirmed | `slot=<u16> shard_map_version=<u64>` | Table name (when known) |
| `HD002` | `5902` | `409 Conflict` | Session pin (`hdb.expected_shard_map_version` or `hdb.expected_authority_epoch`) disagrees with node | `shard_map_version=<u64> authority_epoch=<u64>` | Omitted |
| `HD003` | `5903` | `409 Conflict` | Reference-table write without `hdb.reference_broadcast = on`, or `hdb_reference_expect` mismatch | `reference_version=<u64>` | Table name |

### Session Pins

HeliosProxy or an application session may pin expectations:

```sql
SET hdb.expected_shard_map_version = 4;
SET hdb.expected_authority_epoch = 2;
```

Setting `0` (or `RESET`) clears a pin. When a pin disagrees with the node's current map version or authority epoch, every statement — including `COMMIT` of an open transaction — is refused with `HD002` except session-inspection and recovery commands (`SET`, `RESET`, `SHOW`, `DISCARD`, `ROLLBACK`, `ABORT`, and `SELECT set_config(...)`).

---

## 8. Online Slot-Range Moves (`NSHRD001`)

Configured under `[shard]`:
- `move_listen = "host:port"`
- `move_token_file = "/path/to/move.token"` (32 raw bytes, mode `0600`)
- `move_tls_enabled`, `move_tls_cert_path`, `move_tls_key_path`, `move_tls_ca_path`, `allow_insecure_remote`
- `move_batch_rows`, `move_copy_rate` (bytes/sec throttle), `max_concurrent_moves`, `drop_retention_secs`

### Move Statements

```sql
-- On target primary:
IMPORT SHARD RANGE (8192, 16383) FROM '10.0.0.1:9110';
IMPORT SHARD RANGE (8192, 16383) ABORT [FORCE];
IMPORT SHARD RANGE (8192, 16383) FINALIZE FORCE;

-- On source primary:
EXPORT SHARD RANGE (8192, 16383) [TO 'shard-b'] FINALIZE [VERSION 2] [TIMEOUT 10000] [MAX LAG 10000] [VERIFY];
EXPORT SHARD RANGE (8192, 16383) ABORT;
DROP SHARD RANGE (8192, 16383) [FORCE];

-- Unified abort on either side:
ALTER SHARD MOVE (8192, 16383) ABORT;
```

### Move Phases & Guarantees

1. **Handshake & Schema Sync**: Target dials source over CRC32-framed `NSHRD001`, verifies identical `cluster_id`, distinct `shard_id`, and writable primary posture, validates existing sharded schemas (`42P16` on mismatch), and auto-creates missing sharded tables, partitions, constraints, and secondary indexes. Source installs `exporting` and drains in-flight writes (`WriteGate::wait_for_writes`); target installs `importing`.
2. **Snapshot Copy & `WriteGate` Dirty Log**: Source streams rows in `[first..=last]`; concurrent main-branch mutations on source append `shard:dirty:{move_id}:{seq:020}` records in the **same RocksDB `WriteBatch`**. Target applies rows idempotently under `ImportOrDropPermit` while keeping them hidden from queries.
3. **Freeze, Optional `VERIFY`, & Commit Point**: `EXPORT ... FINALIZE` freezes the range in `handover` (serving reads, refusing writes with `HD001`), drains remaining dirty records (`is_final = true`), optionally verifies per-table `(row_count, pk_xxh64_xor)` digests across both nodes (`VERIFY`), records durable `prepared` on target, and commits `retained` + new `shard_map_version` on source (`exported`) before target installs `owned` (`done`). If `Prepared` does not arrive within `TIMEOUT`, source reverts `handover` -> `exporting` with zero data loss; if source crashes during `handover` before step 5, startup recovery reverts `handover` -> `exporting`.
4. **Retention & Drop**: Retained rows on the source remain until `DROP SHARD RANGE` runs (requiring `target_done` and `drop_retention_secs` unless `FORCE` is given), which deletes retained rows in bounded batches and transitions the range to `absent` without changing `shard_map_version`.

---

## 9. Automatic Shard Rebalancer

When `[shard] peers` lists the cluster's shard primaries (`shard_id`, `sql_addr`, `move_addr`), Nano's built-in rebalancer can balance slot, row, or byte skew automatically:

```sql
ALTER SHARD REBALANCER CHECK;    -- Dry-run planner: returns (source_shard, target_shard, slot_start, slot_end, reason)
ALTER SHARD REBALANCER STEP;     -- Execute at most one bounded move synchronously
ALTER SHARD REBALANCER ENABLE;   -- Enable periodic background rebalancing
ALTER SHARD REBALANCER DISABLE;  -- Disable periodic background rebalancing
```

- **Safety invariant**: The rebalancer never mutates `shard:map` or table rows directly; it drives `IMPORT SHARD RANGE`, catch-up polling, `EXPORT SHARD RANGE ... FINALIZE VERSION <v> VERIFY`, and `DROP SHARD RANGE` over the admin SQL wire and `NSHRD001`.
- **Single coordinator**: Only a writable primary runs the loop, and when multiple primaries enable `rebalancer_enabled`, only the reachable healthy primary with the lexicographically lowest `shard_id` acts as leader (`max_concurrent_moves = 1` cluster-wide).

---

## 10. Reference Tables (Design B)

- `SELECT hdb_table_digest('table_name')` returns `"<row_count>:<xor_xxh64_hex16>"` over all visible rows.
- `SELECT hdb_reference_expect('table_name', expected)` accepts either an integer `content_version` or a `"<row_count>:<hex>"` digest string and raises `HD003` (`DETAIL: reference_version=<actual>`) if the table has drifted.

---

## 11. System Views & Admin Commands

### Dictionary Views (`src/sql/dict/views.rs`)

- `hdb_shard_identity`: `cluster_id`, `shard_id`, `node_id`, `role`, `authority_epoch`, `writable`, `commit_position`, `shard_map_version`, `map_confirmed`, `capabilities`, `sync_state`, `min_acks`.
- `hdb_shards`: `shard_id`, `first_slot`, `last_slot`, `slot_count`, `state`, `shard_map_version`, `since_position`, `since_time`, `move_id`, `rows`, `bytes` (covers all 16,384 slots).
- `hdb_shard_keys`: `table_schema`, `table_name`, `ordinal`, `column_name`, `data_type`, `key_family`, `hash`.
- `hdb_shard_tables`: `table_schema`, `table_name`, `class`, `shard_key`, `content_version`, `last_write_position`.
- `hdb_shard_moves`: `move_id`, `side`, `first_slot`, `last_slot`, `state`, `peer_shard_id`, `peer_node_id`, `peer_address` (admin-only), `peer_epoch`, `started_at`, `updated_at`, `rows_copied`, `bytes_copied`, `pending_changes`, `source_position`, `handover_position`, `shard_map_version_after`, `standby_acknowledged`, `target_done`, `last_error` (admin-only), `freeze_ms`, `no_server_ms`, `copy_ms`, `catchup_ms`, `handover_ms`, `abortable`, `abort_reason`.
- `hdb_shard_rebalancer`: `enabled`, `is_leader`, `last_check_at`, `last_move_id`, `planned_source`, `planned_target`, `planned_range`, `status`, `last_error`.

### CLI (`heliosdb-nano shard ...`) & Shell (`\shard ...`)

`identity`, `map`, `keys`, `tables`, `moves`, `slot`, `set-id`, `set-map`, `confirm-map`, `import`, `finalize`, `abort`, `drop-range` (see `docs/reference/admin-commands.md`).

---

## 12. Feature Interactions & 5.0 Limits

- **Time Travel (`AS OF`)**: Historical snapshots do not move with a slot range. `AS OF` queries on a sharded table targeting a timestamp or SCN earlier than a served range's `since_time` / `arrived_at_scn` fail closed naming the range's arrival horizon rather than returning an incomplete empty set.
- **Branches**: Shard metadata is node-level (`SET`/`DROP SHARD KEY` run on `main` only, `0A000` on a branch). `MERGE BRANCH` validates every merged row through `ShardGuard`. Online moves copy the `main` branch only.
- **Physical Standbys**: `shard:identity`, `shard:map`, `meta:shardkey:*`, `meta:shardclass:*`, `meta:shardrefver:*`, `shard:move:*`, and `shard:dirty:*` replicate verbatim to physical standbys; `DerivedStateListener::on_shard_state_change` updates the standby's in-memory `ShardMapView` immediately upon WAL batch publication.
- **Materialized Views & Change Events**: Map changes mark materialized views over sharded tables stale (`last_refresh = NULL`). Background `IMPORT` and `DROP SHARD RANGE` writes emit no triggers, no realtime/NOTIFY events, no MV deltas, and no serializable read-set conflicts.
- **Sequences**: Sequences and `GENERATED ... AS IDENTITY` counters are node-local; multi-shard deployments should use `UUID` keys or disjoint per-shard sequence `START` / `INCREMENT` steps.

---

## 13. Router Conformance Checklist (HeliosProxy)

1. Verify all 46 vectors in `docs/reference/shard-node-vectors.json` produce identical canonical bytes, XXH64 hashes, and 14-bit slots.
2. Ingest the 8 startup `hdb_*` `ParameterStatus` frames and update routing tables when `hdb_shard_map_version`, `hdb_writable`, `hdb_role`, or `hdb_authority_epoch` arrive before `ReadyForQuery`.
3. Poll `/ready` `identity` to detect fenced, standby, or map-unconfirmed nodes prior to routing writes. The unauthenticated `/`, `/health`, and `/ready` endpoints expose only the 9 non-secret `identity` fields (`cluster_id`, `shard_id`, `node_id`, `role`, `authority_epoch`, `writable`, `commit_position`, `shard_map_version`, `capabilities`), with no user data, version, or credentials.
4. Set `hdb.expected_shard_map_version` / `hdb.expected_authority_epoch` on pooled backend sessions when strict fencing is required, refreshing topology on `HD001` or `HD002`.
5. On `HD001`, parse `DETAIL` (`slot=<u16> shard_map_version=<u64>`, ignoring unknown trailing `key=value` pairs) and retry idempotent reads after refreshing the map.
6. Set `SET LOCAL hdb.reference_broadcast = on` (and optional `SELECT hdb_reference_expect('t', ver)`) when broadcasting writes to `SHARD REFERENCE` tables.
