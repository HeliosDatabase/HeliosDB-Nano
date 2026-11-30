# Operating a Sharded HeliosDB-Nano Cluster

This guide walks through initializing a two-shard HeliosDB-Nano cluster (`shard-a` and `shard-b`), declaring sharded, reference, and local tables, installing the initial 16,384-slot map, moving half the hash ring online with zero row loss, enabling automatic rebalancing, and handling physical standby failover with session pins.

In a sharded deployment, each HeliosDB-Nano primary (with its optional physical standbys) owns a subset of the 16,384 hash slots (`0..=16383`), while **HeliosProxy** routes client SQL connections using the live map and `ParameterStatus` notifications.

---

## 1. Initialize Two Shard Primaries

Generate a shared cluster UUID and a 32-byte `0600` move token file used to authenticate online range transfers (`NSHRD001`):

```bash
CLUSTER_ID="$(uuidgen)"
head -c 32 /dev/urandom > /var/lib/helios/move.token
chmod 600 /var/lib/helios/move.token

heliosdb-nano init /var/lib/helios/shard-a --cluster-id "$CLUSTER_ID" --shard-id shard-a
heliosdb-nano init /var/lib/helios/shard-b --cluster-id "$CLUSTER_ID" --shard-id shard-b
```

Configure `[shard]` in each node's `heliosdb.toml`:

```toml
# /var/lib/helios/shard-a/heliosdb.toml
[shard]
move_listen = "127.0.0.1:9110"
move_token_file = "/var/lib/helios/move.token"
```

```toml
# /var/lib/helios/shard-b/heliosdb.toml
[shard]
move_listen = "127.0.0.1:9120"
move_token_file = "/var/lib/helios/move.token"
```

Each node persists its own unique `node_id` in `NANO-NODE.json` (excluded from physical checkpoints so standbys never inherit their primary's `node_id`) while storing the shared `cluster_id` and `shard_id` in the replicated keyspace (`shard:identity`).

---

## 2. Install the Initial 16,384-Slot Ownership Map

A newly initialized shard node has `shard_map_version = 0` and refuses reads and writes on sharded tables (`HD001`) until an administrator assigns its initial map over the admin socket (`heliosdb-nano shard ...` or SQL):

```bash
# Assign all 16,384 slots to shard-a initially, and 0 slots to shard-b:
heliosdb-nano shard set-map --data-dir /var/lib/helios/shard-a --version 1 --owned 0-16383 --yes
```

On `shard-b` (via admin SQL):

```sql
ALTER SHARD MAP SET VERSION 1 OWNED ();
```

Inspect identity and slot ownership at any time:

```sql
SELECT cluster_id, shard_id, role, writable, shard_map_version, capabilities
FROM hdb_shard_identity;

SELECT shard_id, first_slot, last_slot, slot_count, state, rows, bytes
FROM hdb_shards;
```

---

## 3. Declare Sharded, Reference, and Local Tables

Create tables according to how their data lives across shards:

```sql
-- 1. Reference table (replicated across every shard by HeliosProxy or an admin broadcaster):
CREATE TABLE currencies (
    code TEXT PRIMARY KEY,
    symbol TEXT NOT NULL
) SHARD REFERENCE;

-- 2. Sharded table (co-located by tenant_id; PK includes the shard key):
CREATE TABLE orders (
    tenant_id BIGINT NOT NULL,
    order_id  BIGINT NOT NULL,
    currency  TEXT NOT NULL REFERENCES currencies(code),
    amount    NUMERIC NOT NULL,
    PRIMARY KEY (tenant_id, order_id)
) SHARD KEY (tenant_id);

-- 3. Co-located child table (FK allowed because both tables shard on tenant_id):
CREATE TABLE order_items (
    tenant_id BIGINT NOT NULL,
    order_id  BIGINT NOT NULL,
    line_no   INT NOT NULL,
    sku       TEXT NOT NULL,
    PRIMARY KEY (tenant_id, order_id, line_no),
    FOREIGN KEY (tenant_id, order_id) REFERENCES orders(tenant_id, order_id)
) SHARD KEY (tenant_id);

-- 4. Node-local staging/bookkeeping table (never moved or broadcast-gated):
CREATE TABLE worker_heartbeats (
    worker_id TEXT PRIMARY KEY,
    seen_at   TIMESTAMPTZ NOT NULL
) SHARD LOCAL;
```

Writing to `currencies` without declaring a broadcast fails with `HD003`. An administrator or HeliosProxy updates reference tables across all shards with:

```sql
BEGIN;
SET LOCAL hdb.reference_broadcast = on;
SELECT hdb_reference_expect('currencies', 0);
INSERT INTO currencies VALUES ('USD', '$'), ('EUR', '€');
COMMIT;

SELECT hdb_table_digest('currencies');
```

You can inspect which slot any key hashes to with:

```sql
SELECT hdb_shard_slot('orders', 42);
SELECT hdb_shard_slot_for('bigint', 42);
```

---

## 4. Move a Slot Range Online (`8192..=16383` -> `shard-b`)

To split the cluster evenly without downtime:

1. **Start the background copy and delta stream on `shard-b`**:
   ```sql
   -- Connected to shard-b's admin socket:
   IMPORT SHARD RANGE (8192, 16383) FROM '127.0.0.1:9110';
   ```
   `shard-b` automatically creates any missing sharded tables, partitions, and secondary indexes from `shard-a`'s catalog, copies existing rows in `8192..=16383`, and tails `shard-a`'s `WriteGate` dirty-key log while `shard-a` continues serving normal OLTP reads and writes. Imported rows on `shard-b` remain hidden until takeover.

2. **Monitor progress on either node**:
   ```sql
   SELECT move_id, side, state, rows_copied, bytes_copied, pending_changes
   FROM hdb_shard_moves;
   ```

3. **Finalize the handover on `shard-a` with cryptographic PK verification**:
   ```sql
   -- Connected to shard-a's admin socket once state = 'catching_up':
   EXPORT SHARD RANGE (8192, 16383) TO 'shard-b' FINALIZE VERSION 2 TIMEOUT 10000 VERIFY;
   ```
   `shard-a` briefly freezes writes to `8192..=16383` (`handover`), ships the final delta, verifies exact per-table row counts and primary-key XXH64 digests with `shard-b`, commits `retained` at map version `2`, and hands ownership to `shard-b`.
   - Clients sending queries for `8192..=16383` to `shard-a` immediately receive SQLSTATE `HD001` (`DETAIL: slot=<n> shard_map_version=2`, `HINT: ... owner_shard_id=shard-b`) plus an asynchronous `ParameterStatus` (`hdb_shard_map_version = 2`) before `ReadyForQuery`.

4. **Reclaim retained rows on `shard-a`**:
   After the retention window (`shard.drop_retention`, default `24h`, or immediately with `FORCE`), purge the retained copy on `shard-a`:
   ```sql
   DROP SHARD RANGE (8192, 16383) FORCE;
   ```

---

## 5. Enable Automatic Rebalancing

Instead of running manual `IMPORT` / `FINALIZE` commands when adding new shards, configure peer admin and move endpoints under `[shard]` on your shard primaries:

```toml
[shard]
rebalancer_enabled = false
rebalance_interval_secs = 60
rebalance_imbalance_percent = 15
rebalance_max_batch_slots = 512
rebalance_metric = "bytes" # "bytes" | "rows" | "slots"

[[shard.peers]]
shard_id = "shard-a"
sql_addr = "/var/lib/helios/shard-a/.s.hdb.admin"
move_addr = "127.0.0.1:9110"

[[shard.peers]]
shard_id = "shard-b"
sql_addr = "/var/lib/helios/shard-b/.s.hdb.admin"
move_addr = "127.0.0.1:9120"
```

Preview the planner's next move or enable continuous convergence:

```sql
ALTER SHARD REBALANCER CHECK;
ALTER SHARD REBALANCER STEP;
ALTER SHARD REBALANCER ENABLE;
SELECT * FROM hdb_shard_rebalancer;
```

---

## 6. Standby Failover, Causal Reads, and Session Pins

- **Physical standbys**: Attach physical standbys to each shard primary as usual (`docs/guides/physical-standby.md`). Standbys replicate `shard:identity` and `shard:map` automatically, enforce slot ownership on read-only queries, and advertise `hdb_writable = off`.
- **Causal read-your-writes on standbys**: Wait for a primary's `commit_position` before reading from a standby:
  ```sql
  SELECT hdb_wait_for_position('0/1A40', 2000);
  ```
- **Session fencing across failover**: HeliosProxy pins backend connections to the expected map version and authority epoch:
  ```sql
  SET hdb.expected_shard_map_version = 2;
  SET hdb.expected_authority_epoch = 1;
  ```
  If a standby promotes (`authority_epoch` increments to `2`) or the shard map advances, any stale statement or in-flight `COMMIT` fails closed with `HD002` (`DETAIL: shard_map_version=... authority_epoch=...`).
- **Backup restoration**: Restoring a physical backup sets `map_confirmed = false` so a snapshot restored from an older map version never serves stale slot ownership silently. Verify `hdb_shards` and re-arm the node with `ALTER SHARD MAP CONFIRM`.
