**Change replication synchronization and lag settings on a running node.**

Previously, `replication.sync_mode`, `replication.min_acks`, `replication.sync_timeout_ms`, `replication.sync_timeout_action`, `replication.max_standby_lag`, and `replication.on_unrecoverable` required editing the configuration file and restarting the server.

All six parameters now have `sighup` reload context and take effect online via `ALTER SYSTEM SET ...` followed by `SELECT pg_reload_conf()` (or `SIGHUP`), as well as `ALTER REPLICATION [CHECK] SET <key> = <value> [FORCE]` on an admin session, persisted in `heliosdb.auto.conf`. In-flight synchronous commits finish under the rule they started with, and tightening quorum without enough connected standbys is refused unless `FORCE` is given. Verified in `tests/ha_online_settings.rs`.
