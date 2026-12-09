# Connection Routing, Load Balancing & Sharded Topologies

For production topologies combining a HeliosDB-Nano primary, read-only physical standbys, or multi-shard clusters, place **[HeliosProxy](https://github.com/HeliosDatabase/HeliosDB-Proxy)** in front of Nano instances.

## Capabilities with `HeliosProxy`

- **Read/write splitting** across a primary and physical standbys
- **16,384-slot shard routing** (`SHARD KEY`, live `shard_map_version` + `ParameterStatus` updates, and online range migration `NSHRD001`)
- **Automated failover & session handling:** Coordinates with Nano v5.0's online standby promotion (`SELECT pg_promote(true, 60)`, `SWITCHOVER TO`, `FENCE` / `UNFENCE` / `DEMOTE TO` — see [Online HA Operations](ha-operations.md)) alongside Oracle TAF-style client replay
- **Connection pooling** & **TLS termination**
- **Health checks & circuit breakers** backed by Nano readiness SQL and HTTP endpoints

## Recommended High-Availability Production Topology

```
           ┌────────────────┐
    psql ─▶│                │──▶ HeliosDB Nano (primary, read+write; PostgreSQL, MySQL, HTTP)
           │  HeliosProxy   │──▶ HeliosDB Nano (standby, read-only; PostgreSQL wire)
           │                │──▶ HeliosDB Nano (standby, read-only; PostgreSQL wire)
           └────────────────┘
```

1. **Deploy 1 primary + physical standbys:** Remote standbys replicate over TLS (`--replication-tls` on the primary, `--primary-ca` on each standby; see [Physical Standby](physical-standby.md)).
2. **Route & check readiness:** `HeliosProxy` sends read-write traffic to the primary and read-only queries to standbys where `SELECT heliosdb_require_ready()` succeeds, using `pg_last_wal_replay_lsn()` (and HTTP `/ready` `200`) to enforce lag bounds.
3. **Protocol awareness:** Physical standbys serve PostgreSQL wire (`5432`) read-only queries; direct MySQL wire (`3306`) and REST/HTTP (`8080`) traffic to the primary.

## Sharded Scale-Out Topology

For multi-terabyte / horizontal write scale, deploy partitioned Nano shard primaries behind `HeliosProxy` (with optional physical standbys per shard):

- Verified on official `pgbench` across a **3-shard + `HeliosProxy`** cluster (`16,384` slots): **50,000 qps** (`-S`), **9,465 tps** co-located OLTP (`-M prepared`), and **2,815 tps** 3-shard fan-out `tpcb-like` (`-M simple`).
- Full setup walkthrough: [Operating a Sharded Cluster](shard-node.md) · [Online HA Operations](ha-operations.md).
