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
