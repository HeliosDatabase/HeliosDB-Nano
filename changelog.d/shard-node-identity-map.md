**Add cluster/shard/node identity, `SHARD KEY` / `SHARD LOCAL` / `SHARD REFERENCE` DDL, and durable 16,384-slot shard map.**

Previously nodes lacked persistent node/cluster/shard identity records, table sharding class declarations, and a replicated 16,384-slot ownership map.

`NANO-NODE.json` (mode `0600`, preserved locally across standby bootstrap and checkpoint restore), `shard:identity`, `meta:shardkey:` / `meta:shardclass:`, and `shard:map` now persist and replicate node identity, `SHARD KEY` / `SHARD LOCAL` / `SHARD REFERENCE` table declarations (preserving declarations across binary and SQL dumps), `/ready` and `/health` `identity` blocks, `hdb_wait_for_position`, `heliosdb-nano init --cluster-id [--shard-id]`, `ALTER SYSTEM SET CLUSTER ID | SHARD ID`, and `ALTER SHARD MAP SET VERSION ... | CONFIRM`.
