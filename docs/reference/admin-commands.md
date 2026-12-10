# Administrative commands

<!-- Generated from src/admin/commands.rs (`reference_markdown`); do not edit by hand. -->

Every administrative operation is one SQL statement with three spellings: the statement itself (psql over the admin socket), the shell command and the CLI command. The CLI command connects to the admin socket of the server that owns the data directory (`-d <data-dir>` or `--socket <path>`), runs the statement and prints the result (`--format table|json|csv`). Exit codes: 0 success, 1 the server refused or failed (its message and SQLSTATE on stderr), 2 usage, 3 no server is running. A command marked *confirm* asks on a terminal and needs `--yes` otherwise.

## branch

| CLI | Shell | SQL | What it does |
|---|---|---|---|
| `heliosdb-nano branch list` | `\branches` | `SHOW BRANCHES` | List the database branches |
| `heliosdb-nano branch create <name> [<from>]` | `\admin branch create <name> [<from>]` | `CREATE BRANCH {name} FROM {from}` | Create a branch |
| `heliosdb-nano branch drop <name>` | `\admin branch drop <name>` | `DROP BRANCH {name}` | Drop a branch *confirm* |
| `heliosdb-nano branch merge <name> [<into>]` | `\admin branch merge <name> [<into>]` | `MERGE BRANCH {name} INTO {into}` | Merge a branch into another (last writer wins) *confirm* |

## ha

| CLI | Shell | SQL | What it does |
|---|---|---|---|
| `heliosdb-nano ha status` | `\admin ha status` | `SHOW HA STATUS` | High-availability status |
| `heliosdb-nano ha topology` | `\admin ha topology` | `SHOW TOPOLOGY` | Cluster topology |
| `heliosdb-nano ha switchover-check <node>` | `\admin ha switchover-check <node>` | `SWITCHOVER CHECK '{node}'` | Check that a switchover could proceed |
| `heliosdb-nano ha switchover <node>` | `\admin ha switchover <node>` | `SWITCHOVER TO '{node}'` | Switch the primary role to a node *confirm* |
| `heliosdb-nano ha promote` | `\admin ha promote` | `SELECT pg_promote()` | Promote this standby to primary *confirm* |
| `heliosdb-nano ha standbys` | `\admin ha standbys` | `SELECT * FROM pg_replication_standbys` | List attached replication standbys and lag |
| `heliosdb-nano ha settings-check <key> <value>` | `\admin ha settings-check <key> <value>` | `ALTER REPLICATION CHECK SET {key} = '{value}'` | Preflight an online replication setting change |
| `heliosdb-nano ha settings-set <key> <value>` | `\admin ha settings-set <key> <value>` | `ALTER REPLICATION SET {key} = '{value}'` | Apply and persist an online replication setting change *confirm* |
| `heliosdb-nano ha enable-check` | `\admin ha enable-check` | `ALTER REPLICATION CHECK SET ROLE PRIMARY` | Check that this standalone node can open a replication listener |
| `heliosdb-nano ha enable` | `\admin ha enable` | `ALTER REPLICATION SET ROLE PRIMARY` | Transition this standalone node to a replication primary online *confirm* |
| `heliosdb-nano ha disable-check` | `\admin ha disable-check` | `ALTER REPLICATION CHECK SET ROLE STANDALONE` | Check that this primary can transition to standalone mode |
| `heliosdb-nano ha disable` | `\admin ha disable` | `ALTER REPLICATION SET ROLE STANDALONE` | Stop accepting standbys and transition this primary to standalone *confirm* |
| `heliosdb-nano ha remove-standby-check <node>` | `\admin ha remove-standby-check <node>` | `ALTER REPLICATION CHECK REMOVE STANDBY '{node}'` | Check quorum impact of removing a standby |
| `heliosdb-nano ha remove-standby <node>` | `\admin ha remove-standby <node>` | `ALTER REPLICATION REMOVE STANDBY '{node}'` | Disconnect and forget a standby from the registry *confirm* |
| `heliosdb-nano ha refuse-standby-check <node>` | `\admin ha refuse-standby-check <node>` | `ALTER REPLICATION CHECK REFUSE STANDBY '{node}'` | Check adding a standby to the handshake deny-list |
| `heliosdb-nano ha refuse-standby <node>` | `\admin ha refuse-standby <node>` | `ALTER REPLICATION REFUSE STANDBY '{node}'` | Refuse future replication handshakes from a standby *confirm* |
| `heliosdb-nano ha admit-standby-check <node>` | `\admin ha admit-standby-check <node>` | `ALTER REPLICATION CHECK ADMIT STANDBY '{node}'` | Check removing a standby from the handshake deny-list |
| `heliosdb-nano ha admit-standby <node>` | `\admin ha admit-standby <node>` | `ALTER REPLICATION ADMIT STANDBY '{node}'` | Re-admit a previously refused standby |
| `heliosdb-nano ha repoint-check <endpoint>` | `\admin ha repoint-check <endpoint>` | `ALTER REPLICATION CHECK SET PRIMARY '{endpoint}'` | Check re-pointing this standby to another primary |
| `heliosdb-nano ha repoint <endpoint>` | `\admin ha repoint <endpoint>` | `ALTER REPLICATION SET PRIMARY '{endpoint}'` | Re-point this standby to another primary online *confirm* |
| `heliosdb-nano ha fence-check` | `\admin ha fence-check` | `FENCE CHECK` | Preflight an operator write fence on this node |
| `heliosdb-nano ha fence` | `\admin ha fence` | `FENCE` | Close writes and seal WAL archive on this node (read-only) *confirm* |
| `heliosdb-nano ha unfence-check` | `\admin ha unfence-check` | `UNFENCE CHECK` | Check whether an operator fence can be safely lifted |
| `heliosdb-nano ha unfence` | `\admin ha unfence` | `UNFENCE` | Lift an operator write fence and resume writes *confirm* |
| `heliosdb-nano ha demote-check <endpoint>` | `\admin ha demote-check <endpoint>` | `DEMOTE CHECK TO '{endpoint}'` | Check demoting this node into a standby of a newer primary |
| `heliosdb-nano ha demote <endpoint>` | `\admin ha demote <endpoint>` | `DEMOTE TO '{endpoint}'` | Demote this node in-process into a standby of a newer primary *confirm* |

## maintenance

| CLI | Shell | SQL | What it does |
|---|---|---|---|
| `heliosdb-nano maintenance vacuum` | `\admin maintenance vacuum` | `VACUUM` | Vacuum the database |
| `heliosdb-nano maintenance analyze` | `\admin maintenance analyze` | `ANALYZE` | Refresh planner statistics |
| `heliosdb-nano maintenance checkpoint` | `\admin maintenance checkpoint` | `CHECKPOINT` | Flush everything written to disk |

## mv

| CLI | Shell | SQL | What it does |
|---|---|---|---|
| `heliosdb-nano mv refresh <name>` | `\admin mv refresh <name>` | `REFRESH MATERIALIZED VIEW {name}` | Refresh a materialized view |
| `heliosdb-nano mv list` | `\dmv` | `SELECT * FROM pg_mv_staleness()` | List the materialized views and how stale they are |

## session

| CLI | Shell | SQL | What it does |
|---|---|---|---|
| `heliosdb-nano session list` | `\admin session list` | `SELECT * FROM pg_stat_activity` | List the connections |

## user

| CLI | Shell | SQL | What it does |
|---|---|---|---|
| `heliosdb-nano user list` | `\user list` | `SELECT rolname, rolsuper, rolcanlogin FROM pg_roles` | List the roles |
| `heliosdb-nano user create <name>` | `\admin user create <name>` | `CREATE ROLE {name} WITH LOGIN` | Create a role that can log in |
| `heliosdb-nano user drop <name>` | `\admin user drop <name>` | `DROP ROLE {name}` | Drop a role *confirm* |

## database

| CLI | Shell | SQL | What it does |
|---|---|---|---|
| `heliosdb-nano database list` | `\admin database list` | `SELECT datname FROM pg_database` | List the databases |

## shard

| CLI | Shell | SQL | What it does |
|---|---|---|---|
| `heliosdb-nano shard identity` | `\admin shard identity` | `SELECT * FROM hdb_shard_identity` | Show cluster, shard, and node identity and capabilities |
| `heliosdb-nano shard map` | `\admin shard map` | `SELECT * FROM hdb_shards` | Show the 16,384-slot shard ownership map on this node |
| `heliosdb-nano shard keys` | `\admin shard keys` | `SELECT * FROM hdb_shard_keys` | List declared shard-key columns across user tables |
| `heliosdb-nano shard tables` | `\admin shard tables` | `SELECT * FROM hdb_shard_tables` | List user tables with sharding class and reference version |
| `heliosdb-nano shard moves` | `\admin shard moves` | `SELECT * FROM hdb_shard_moves` | List active and historical shard slot-range moves |
| `heliosdb-nano shard rebalancer` | `\admin shard rebalancer` | `SELECT * FROM hdb_shard_rebalancer` | Show automatic shard rebalancer status |
| `heliosdb-nano shard slot <table> <key>` | `\admin shard slot <table> <key>` | `SELECT hdb_shard_slot_for('{table}', '{key}') AS slot` | Compute the canonical 14-bit shard slot for a single-column key |
| `heliosdb-nano shard set-id <shard>` | `\admin shard set-id <shard>` | `ALTER SYSTEM SET SHARD ID = '{shard}'` | Assign the shard identifier of this node |
| `heliosdb-nano shard reset-id` | `\admin shard reset-id` | `ALTER SYSTEM RESET SHARD ID` | Clear the shard identifier when no slots are owned *confirm* |
| `heliosdb-nano shard set-map <version> <ranges>` | `\admin shard set-map <version> <ranges>` | `ALTER SHARD MAP SET VERSION {version} OWNED ({ranges})` | Install a new shard map version with owned slot ranges *confirm* |
| `heliosdb-nano shard confirm-map` | `\admin shard confirm-map` | `ALTER SHARD MAP CONFIRM` | Confirm a restored shard ownership map |
| `heliosdb-nano shard import <first> <last> <from>` | `\admin shard import <first> <last> <from>` | `IMPORT SHARD RANGE ({first}, {last}) FROM '{from}'` | Start or resume importing a slot range from source move endpoint(s) |
| `heliosdb-nano shard finalize <first> <last>` | `\admin shard finalize <first> <last>` | `EXPORT SHARD RANGE ({first}, {last}) FINALIZE` | Freeze, drain, and hand over an exporting slot range |
| `heliosdb-nano shard abort <first> <last>` | `\admin shard abort <first> <last>` | `ALTER SHARD MOVE ({first}, {last}) ABORT` | Abort an in-flight range move prior to the commit point *confirm* |
| `heliosdb-nano shard drop-range <first> <last>` | `\admin shard drop-range <first> <last>` | `DROP SHARD RANGE ({first}, {last})` | Purge retained rows of a moved slot range after retention *confirm* |
| `heliosdb-nano shard drop-range-force <first> <last>` | `\admin shard drop-range-force <first> <last>` | `DROP SHARD RANGE ({first}, {last}) FORCE` | Immediately purge retained rows of a moved slot range *confirm* |
| `heliosdb-nano shard rebalance-enable` | `\admin shard rebalance-enable` | `ALTER SHARD REBALANCER ENABLE` | Enable automatic shard rebalancing on this node |
| `heliosdb-nano shard rebalance-disable` | `\admin shard rebalance-disable` | `ALTER SHARD REBALANCER DISABLE` | Disable automatic shard rebalancing on this node |
| `heliosdb-nano shard rebalance-check` | `\admin shard rebalance-check` | `ALTER SHARD REBALANCER CHECK` | Dry-run the shard rebalancer skew planner |
| `heliosdb-nano shard rebalance-step` | `\admin shard rebalance-step` | `ALTER SHARD REBALANCER STEP` | Execute at most one planned shard rebalance move |
