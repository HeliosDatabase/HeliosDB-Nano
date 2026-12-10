//! The table of administrative commands: one entry per operation, each with
//! the SQL statement it sends, the CLI path (`heliosdb-nano <group> <verb>`)
//! and the shell spelling (a registry command, or `\admin <group> <verb>`).
//! The CLI parser (`cli::admin`), the shell's `\admin` command, the reference
//! text ([`reference_markdown`]) and the tests are generated from this table.
//!
//! Grammar decision: an operation reuses the statement the server already
//! has (`SHOW BRANCHES`, `CREATE BRANCH`, `SWITCHOVER TO`, ...); only an
//! operation without one gets a new statement, spelled `HELIOS <NOUN> <VERB>`.

/// How an argument's value is checked before it goes into a statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArgKind {
    /// An identifier: letters, digits, `_`.
    Ident,
    /// A node id or alias: letters, digits, `_`, `-`; sent quoted.
    Node,
    /// A `host:port` replication endpoint: letters, digits, `.`, `:`, `-`, `[`, `]`, `,`; sent quoted.
    Endpoint,
    /// A replication setting key: letters, digits, `.`, `_`, `-`.
    ConfigKey,
    /// A replication setting value or range list: letters, digits, `.`, `_`, `-`, `:`, `/`, `,`; sent quoted.
    ConfigValue,
}

/// One argument of a command.
#[derive(Clone, Copy, Debug)]
pub struct ArgSpec {
    pub name: &'static str,
    pub kind: ArgKind,
    /// `None`: required.
    pub default: Option<&'static str>,
    pub help: &'static str,
}

/// One administrative operation.
#[derive(Clone, Copy, Debug)]
pub struct AdminCommand {
    pub group: &'static str,
    pub verb: &'static str,
    pub summary: &'static str,
    /// The shell spelling: a backslash command of the shell's registry
    /// (`\branches`) when one already does this, otherwise the generic
    /// `\admin <group> <verb>`, which runs this entry's statement.
    pub shell: &'static str,
    /// The statement; `{name}` is replaced by the argument `name`.
    pub sql: &'static str,
    pub args: &'static [ArgSpec],
    /// Asks for confirmation on a terminal, `--yes` otherwise.
    pub destructive: bool,
    /// Can also run in-process on a stopped data directory.
    pub offline: bool,
}

const NAME: ArgSpec = ArgSpec {
    name: "name",
    kind: ArgKind::Ident,
    default: None,
    help: "name",
};

const NODE: ArgSpec = ArgSpec {
    name: "node",
    kind: ArgKind::Node,
    default: None,
    help: "node id or alias",
};

const ENDPOINT: ArgSpec = ArgSpec {
    name: "endpoint",
    kind: ArgKind::Endpoint,
    default: None,
    help: "primary replication endpoint (host:port)",
};

const CONFIG_KEY: ArgSpec = ArgSpec {
    name: "key",
    kind: ArgKind::ConfigKey,
    default: None,
    help: "replication setting name",
};

const CONFIG_VAL: ArgSpec = ArgSpec {
    name: "value",
    kind: ArgKind::ConfigValue,
    default: None,
    help: "setting value",
};

/// Every administrative command.
pub const COMMANDS: &[AdminCommand] = &[
    AdminCommand {
        group: "branch",
        verb: "list",
        summary: "List the database branches",
        shell: "\\branches",
        sql: "SHOW BRANCHES",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "branch",
        verb: "create",
        summary: "Create a branch",
        shell: "\\admin branch create",
        sql: "CREATE BRANCH {name} FROM {from}",
        args: &[
            NAME,
            ArgSpec {
                name: "from",
                kind: ArgKind::Ident,
                default: Some("main"),
                help: "parent branch",
            },
        ],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "branch",
        verb: "drop",
        summary: "Drop a branch",
        shell: "\\admin branch drop",
        sql: "DROP BRANCH {name}",
        args: &[NAME],
        destructive: true,
        offline: true,
    },
    AdminCommand {
        group: "branch",
        verb: "merge",
        summary: "Merge a branch into another (last writer wins)",
        shell: "\\admin branch merge",
        sql: "MERGE BRANCH {name} INTO {into}",
        args: &[
            NAME,
            ArgSpec {
                name: "into",
                kind: ArgKind::Ident,
                default: Some("main"),
                help: "target branch",
            },
        ],
        destructive: true,
        offline: true,
    },
    AdminCommand {
        group: "ha",
        verb: "status",
        summary: "High-availability status",
        shell: "\\admin ha status",
        sql: "SHOW HA STATUS",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "topology",
        summary: "Cluster topology",
        shell: "\\admin ha topology",
        sql: "SHOW TOPOLOGY",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "switchover-check",
        summary: "Check that a switchover could proceed",
        shell: "\\admin ha switchover-check",
        sql: "SWITCHOVER CHECK '{node}'",
        args: &[NODE],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "switchover",
        summary: "Switch the primary role to a node",
        shell: "\\admin ha switchover",
        sql: "SWITCHOVER TO '{node}'",
        args: &[NODE],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "maintenance",
        verb: "vacuum",
        summary: "Vacuum the database",
        shell: "\\admin maintenance vacuum",
        sql: "VACUUM",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "maintenance",
        verb: "analyze",
        summary: "Refresh planner statistics",
        shell: "\\admin maintenance analyze",
        sql: "ANALYZE",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "mv",
        verb: "refresh",
        summary: "Refresh a materialized view",
        shell: "\\admin mv refresh",
        sql: "REFRESH MATERIALIZED VIEW {name}",
        args: &[NAME],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "session",
        verb: "list",
        summary: "List the connections",
        shell: "\\admin session list",
        sql: "SELECT * FROM pg_stat_activity",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "promote",
        summary: "Promote this standby to primary",
        shell: "\\admin ha promote",
        sql: "SELECT pg_promote()",
        args: &[],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "standbys",
        summary: "List attached replication standbys and lag",
        shell: "\\admin ha standbys",
        sql: "SELECT * FROM pg_replication_standbys",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "settings-check",
        summary: "Preflight an online replication setting change",
        shell: "\\admin ha settings-check",
        sql: "ALTER REPLICATION CHECK SET {key} = '{value}'",
        args: &[CONFIG_KEY, CONFIG_VAL],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "settings-set",
        summary: "Apply and persist an online replication setting change",
        shell: "\\admin ha settings-set",
        sql: "ALTER REPLICATION SET {key} = '{value}'",
        args: &[CONFIG_KEY, CONFIG_VAL],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "enable-check",
        summary: "Check that this standalone node can open a replication listener",
        shell: "\\admin ha enable-check",
        sql: "ALTER REPLICATION CHECK SET ROLE PRIMARY",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "enable",
        summary: "Transition this standalone node to a replication primary online",
        shell: "\\admin ha enable",
        sql: "ALTER REPLICATION SET ROLE PRIMARY",
        args: &[],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "disable-check",
        summary: "Check that this primary can transition to standalone mode",
        shell: "\\admin ha disable-check",
        sql: "ALTER REPLICATION CHECK SET ROLE STANDALONE",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "disable",
        summary: "Stop accepting standbys and transition this primary to standalone",
        shell: "\\admin ha disable",
        sql: "ALTER REPLICATION SET ROLE STANDALONE",
        args: &[],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "remove-standby-check",
        summary: "Check quorum impact of removing a standby",
        shell: "\\admin ha remove-standby-check",
        sql: "ALTER REPLICATION CHECK REMOVE STANDBY '{node}'",
        args: &[NODE],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "remove-standby",
        summary: "Disconnect and forget a standby from the registry",
        shell: "\\admin ha remove-standby",
        sql: "ALTER REPLICATION REMOVE STANDBY '{node}'",
        args: &[NODE],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "refuse-standby-check",
        summary: "Check adding a standby to the handshake deny-list",
        shell: "\\admin ha refuse-standby-check",
        sql: "ALTER REPLICATION CHECK REFUSE STANDBY '{node}'",
        args: &[NODE],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "refuse-standby",
        summary: "Refuse future replication handshakes from a standby",
        shell: "\\admin ha refuse-standby",
        sql: "ALTER REPLICATION REFUSE STANDBY '{node}'",
        args: &[NODE],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "admit-standby-check",
        summary: "Check removing a standby from the handshake deny-list",
        shell: "\\admin ha admit-standby-check",
        sql: "ALTER REPLICATION CHECK ADMIT STANDBY '{node}'",
        args: &[NODE],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "admit-standby",
        summary: "Re-admit a previously refused standby",
        shell: "\\admin ha admit-standby",
        sql: "ALTER REPLICATION ADMIT STANDBY '{node}'",
        args: &[NODE],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "repoint-check",
        summary: "Check re-pointing this standby to another primary",
        shell: "\\admin ha repoint-check",
        sql: "ALTER REPLICATION CHECK SET PRIMARY '{endpoint}'",
        args: &[ENDPOINT],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "repoint",
        summary: "Re-point this standby to another primary online",
        shell: "\\admin ha repoint",
        sql: "ALTER REPLICATION SET PRIMARY '{endpoint}'",
        args: &[ENDPOINT],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "fence-check",
        summary: "Preflight an operator write fence on this node",
        shell: "\\admin ha fence-check",
        sql: "FENCE CHECK",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "fence",
        summary: "Close writes and seal WAL archive on this node (read-only)",
        shell: "\\admin ha fence",
        sql: "FENCE",
        args: &[],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "unfence-check",
        summary: "Check whether an operator fence can be safely lifted",
        shell: "\\admin ha unfence-check",
        sql: "UNFENCE CHECK",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "unfence",
        summary: "Lift an operator write fence and resume writes",
        shell: "\\admin ha unfence",
        sql: "UNFENCE",
        args: &[],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "demote-check",
        summary: "Check demoting this node into a standby of a newer primary",
        shell: "\\admin ha demote-check",
        sql: "DEMOTE CHECK TO '{endpoint}'",
        args: &[ENDPOINT],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "demote",
        summary: "Demote this node in-process into a standby of a newer primary",
        shell: "\\admin ha demote",
        sql: "DEMOTE TO '{endpoint}'",
        args: &[ENDPOINT],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "maintenance",
        verb: "checkpoint",
        summary: "Flush everything written to disk",
        shell: "\\admin maintenance checkpoint",
        sql: "CHECKPOINT",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "mv",
        verb: "list",
        summary: "List the materialized views and how stale they are",
        shell: "\\dmv",
        sql: "SELECT * FROM pg_mv_staleness()",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "user",
        verb: "list",
        summary: "List the roles",
        shell: "\\user list",
        sql: "SELECT rolname, rolsuper, rolcanlogin FROM pg_roles",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "user",
        verb: "create",
        summary: "Create a role that can log in",
        shell: "\\admin user create",
        sql: "CREATE ROLE {name} WITH LOGIN",
        args: &[NAME],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "user",
        verb: "drop",
        summary: "Drop a role",
        shell: "\\admin user drop",
        sql: "DROP ROLE {name}",
        args: &[NAME],
        destructive: true,
        offline: true,
    },
    AdminCommand {
        group: "database",
        verb: "list",
        summary: "List the databases",
        shell: "\\admin database list",
        sql: "SELECT datname FROM pg_database",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "shard",
        verb: "identity",
        summary: "Show cluster, shard, and node identity and capabilities",
        shell: "\\admin shard identity",
        sql: "SELECT * FROM hdb_shard_identity",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "shard",
        verb: "map",
        summary: "Show the 16,384-slot shard ownership map on this node",
        shell: "\\admin shard map",
        sql: "SELECT * FROM hdb_shards",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "shard",
        verb: "keys",
        summary: "List declared shard-key columns across user tables",
        shell: "\\admin shard keys",
        sql: "SELECT * FROM hdb_shard_keys",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "shard",
        verb: "tables",
        summary: "List user tables with sharding class and reference version",
        shell: "\\admin shard tables",
        sql: "SELECT * FROM hdb_shard_tables",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "shard",
        verb: "moves",
        summary: "List active and historical shard slot-range moves",
        shell: "\\admin shard moves",
        sql: "SELECT * FROM hdb_shard_moves",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "shard",
        verb: "rebalancer",
        summary: "Show automatic shard rebalancer status",
        shell: "\\admin shard rebalancer",
        sql: "SELECT * FROM hdb_shard_rebalancer",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "shard",
        verb: "slot",
        summary: "Compute the canonical 14-bit shard slot for a single-column key",
        shell: "\\admin shard slot",
        sql: "SELECT hdb_shard_slot_for('{table}', '{key}') AS slot",
        args: &[
            ArgSpec {
                name: "table",
                kind: ArgKind::Ident,
                default: None,
                help: "sharded table name",
            },
            ArgSpec {
                name: "key",
                kind: ArgKind::ConfigValue,
                default: None,
                help: "key literal",
            },
        ],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "shard",
        verb: "set-id",
        summary: "Assign the shard identifier of this node",
        shell: "\\admin shard set-id",
        sql: "ALTER SYSTEM SET SHARD ID = '{shard}'",
        args: &[ArgSpec {
            name: "shard",
            kind: ArgKind::Node,
            default: None,
            help: "shard identifier",
        }],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "shard",
        verb: "reset-id",
        summary: "Clear the shard identifier when no slots are owned",
        shell: "\\admin shard reset-id",
        sql: "ALTER SYSTEM RESET SHARD ID",
        args: &[],
        destructive: true,
        offline: true,
    },
    AdminCommand {
        group: "shard",
        verb: "set-map",
        summary: "Install a new shard map version with owned slot ranges",
        shell: "\\admin shard set-map",
        sql: "ALTER SHARD MAP SET VERSION {version} OWNED ({ranges})",
        args: &[
            ArgSpec {
                name: "version",
                kind: ArgKind::Ident,
                default: None,
                help: "strictly increasing map version",
            },
            ArgSpec {
                name: "ranges",
                kind: ArgKind::ConfigValue,
                default: None,
                help: "comma-separated inclusive ranges (e.g. 0-8191,8192-16383)",
            },
        ],
        destructive: true,
        offline: true,
    },
    AdminCommand {
        group: "shard",
        verb: "confirm-map",
        summary: "Confirm a restored shard ownership map",
        shell: "\\admin shard confirm-map",
        sql: "ALTER SHARD MAP CONFIRM",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "shard",
        verb: "import",
        summary: "Start or resume importing a slot range from source move endpoint(s)",
        shell: "\\admin shard import",
        sql: "IMPORT SHARD RANGE ({first}, {last}) FROM '{from}'",
        args: &[
            ArgSpec {
                name: "first",
                kind: ArgKind::Ident,
                default: None,
                help: "first slot (0..16383)",
            },
            ArgSpec {
                name: "last",
                kind: ArgKind::Ident,
                default: None,
                help: "last slot (0..16383)",
            },
            ArgSpec {
                name: "from",
                kind: ArgKind::Endpoint,
                default: None,
                help: "source move endpoint(s) host:port[,host:port]",
            },
        ],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "shard",
        verb: "finalize",
        summary: "Freeze, drain, and hand over an exporting slot range",
        shell: "\\admin shard finalize",
        sql: "EXPORT SHARD RANGE ({first}, {last}) FINALIZE",
        args: &[
            ArgSpec {
                name: "first",
                kind: ArgKind::Ident,
                default: None,
                help: "first slot (0..16383)",
            },
            ArgSpec {
                name: "last",
                kind: ArgKind::Ident,
                default: None,
                help: "last slot (0..16383)",
            },
        ],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "shard",
        verb: "abort",
        summary: "Abort an in-flight range move prior to the commit point",
        shell: "\\admin shard abort",
        sql: "ALTER SHARD MOVE ({first}, {last}) ABORT",
        args: &[
            ArgSpec {
                name: "first",
                kind: ArgKind::Ident,
                default: None,
                help: "first slot (0..16383)",
            },
            ArgSpec {
                name: "last",
                kind: ArgKind::Ident,
                default: None,
                help: "last slot (0..16383)",
            },
        ],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "shard",
        verb: "drop-range",
        summary: "Purge retained rows of a moved slot range after retention",
        shell: "\\admin shard drop-range",
        sql: "DROP SHARD RANGE ({first}, {last})",
        args: &[
            ArgSpec {
                name: "first",
                kind: ArgKind::Ident,
                default: None,
                help: "first slot (0..16383)",
            },
            ArgSpec {
                name: "last",
                kind: ArgKind::Ident,
                default: None,
                help: "last slot (0..16383)",
            },
        ],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "shard",
        verb: "drop-range-force",
        summary: "Immediately purge retained rows of a moved slot range",
        shell: "\\admin shard drop-range-force",
        sql: "DROP SHARD RANGE ({first}, {last}) FORCE",
        args: &[
            ArgSpec {
                name: "first",
                kind: ArgKind::Ident,
                default: None,
                help: "first slot (0..16383)",
            },
            ArgSpec {
                name: "last",
                kind: ArgKind::Ident,
                default: None,
                help: "last slot (0..16383)",
            },
        ],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "shard",
        verb: "rebalance-enable",
        summary: "Enable automatic shard rebalancing on this node",
        shell: "\\admin shard rebalance-enable",
        sql: "ALTER SHARD REBALANCER ENABLE",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "shard",
        verb: "rebalance-disable",
        summary: "Disable automatic shard rebalancing on this node",
        shell: "\\admin shard rebalance-disable",
        sql: "ALTER SHARD REBALANCER DISABLE",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "shard",
        verb: "rebalance-check",
        summary: "Dry-run the shard rebalancer skew planner",
        shell: "\\admin shard rebalance-check",
        sql: "ALTER SHARD REBALANCER CHECK",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "shard",
        verb: "rebalance-step",
        summary: "Execute at most one planned shard rebalance move",
        shell: "\\admin shard rebalance-step",
        sql: "ALTER SHARD REBALANCER STEP",
        args: &[],
        destructive: false,
        offline: false,
    },
];

/// The command at `group verb`.
pub fn find(group: &str, verb: &str) -> Option<&'static AdminCommand> {
    COMMANDS.iter().find(|c| c.group == group && c.verb == verb)
}

/// The distinct group names, in table order.
pub fn groups() -> Vec<&'static str> {
    let mut out: Vec<&'static str> = Vec::new();
    for c in COMMANDS {
        if !out.contains(&c.group) {
            out.push(c.group);
        }
    }
    out
}

impl AdminCommand {
    /// The CLI spelling.
    pub fn cli_path(&self) -> String {
        format!("heliosdb-nano {} {}", self.group, self.verb)
    }

    /// The statement with `values` (in argument order; missing ones take
    /// their default) put in. Values are validated: a bad one is an error.
    pub fn render(&self, values: &[Option<String>]) -> Result<String, String> {
        let mut sql = self.sql.to_string();
        for (i, spec) in self.args.iter().enumerate() {
            let value = values
                .get(i)
                .and_then(|v| v.as_deref())
                .or(spec.default)
                .ok_or_else(|| format!("missing argument <{}>", spec.name))?;
            let ok = !value.is_empty()
                && match spec.kind {
                    ArgKind::Ident => value.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
                    ArgKind::Node => value
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':')),
                    ArgKind::Endpoint => value
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | ':' | '-' | '_' | '[' | ']' | ',')),
                    ArgKind::ConfigKey => value
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')),
                    ArgKind::ConfigValue => value
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ':' | '/' | ',')),
                };
            if !ok {
                return Err(format!(
                    "argument <{}> has characters that are not allowed: {value:?}",
                    spec.name
                ));
            }
            sql = sql.replace(&format!("{{{}}}", spec.name), value);
        }
        Ok(sql)
    }
}

/// The reference page of the administrative commands
/// (`docs/reference/admin-commands.md`), generated from the table.
pub fn reference_markdown() -> String {
    let mut out = String::from(
        "# Administrative commands\n\n\
         <!-- Generated from src/admin/commands.rs (`reference_markdown`); do not edit by hand. -->\n\n\
         Every administrative operation is one SQL statement with three spellings: the statement itself \
         (psql over the admin socket), the shell command and the CLI command. The CLI command connects to \
         the admin socket of the server that owns the data directory (`-d <data-dir>` or `--socket <path>`), \
         runs the statement and prints the result (`--format table|json|csv`). Exit codes: 0 success, \
         1 the server refused or failed (its message and SQLSTATE on stderr), 2 usage, 3 no server is \
         running. A command marked *confirm* asks on a terminal and needs `--yes` otherwise.\n",
    );
    for group in groups() {
        out.push_str(&format!(
            "\n## {group}\n\n| CLI | Shell | SQL | What it does |\n|---|---|---|---|\n"
        ));
        for c in COMMANDS.iter().filter(|c| c.group == group) {
            let args: String = c
                .args
                .iter()
                .map(|a| {
                    if a.default.is_some() {
                        format!(" [<{}>]", a.name)
                    } else {
                        format!(" <{}>", a.name)
                    }
                })
                .collect();
            let confirm = if c.destructive { " *confirm*" } else { "" };
            out.push_str(&format!(
                "| `{}{args}` | `{}{args}` | `{}` | {}{confirm} |\n",
                c.cli_path(),
                c.shell,
                c.sql,
                c.summary
            ));
        }
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn every_entry_has_all_its_spellings() {
        for c in COMMANDS {
            assert!(!c.sql.trim().is_empty(), "{} {}: no statement", c.group, c.verb);
            assert!(!c.summary.is_empty(), "{} {}: no summary", c.group, c.verb);
            for spec in c.args {
                assert!(
                    c.sql.contains(&format!("{{{}}}", spec.name)),
                    "{} {}: <{}> unused",
                    c.group,
                    c.verb,
                    spec.name
                );
            }
            let defaults: Vec<Option<String>> = vec![None; c.args.len()];
            let sample: Vec<Option<String>> = c
                .args
                .iter()
                .zip(defaults)
                .map(|(s, _)| Some(s.default.unwrap_or("x1").to_string()))
                .collect();
            let sql = c.render(&sample).unwrap();
            assert!(!sql.contains('{'), "{sql}");
            assert!(c.cli_path().ends_with(c.verb));
            assert!(c.shell.starts_with('\\'), "{}: no shell spelling", c.cli_path());
        }
    }

    /// The shell spelling is either the generic `\admin <group> <verb>` or a
    /// command of the shell's registry, and it parses with the entry's
    /// arguments.
    #[test]
    fn every_shell_spelling_is_a_shell_command() {
        for c in COMMANDS {
            if let Some(rest) = c.shell.strip_prefix("\\admin ") {
                assert_eq!(rest, format!("{} {}", c.group, c.verb), "{}", c.cli_path());
            } else {
                assert!(
                    crate::repl::registry::all().iter().any(|spec| spec.name == c.shell),
                    "{}: {} is not in the shell's registry",
                    c.cli_path(),
                    c.shell
                );
            }
            let mut line = c.shell.to_string();
            for _ in c.args.iter().filter(|a| a.default.is_none()) {
                line.push_str(" x1");
            }
            assert!(
                crate::repl::MetaCommand::parse(&line).is_some(),
                "{line} does not parse"
            );
        }
    }

    #[test]
    fn no_duplicate_paths() {
        for (i, a) in COMMANDS.iter().enumerate() {
            for b in &COMMANDS[i + 1..] {
                assert!(!(a.group == b.group && a.verb == b.verb));
            }
        }
    }

    #[test]
    fn render_rejects_injection_and_fills_defaults() {
        let c = find("branch", "create").unwrap();
        assert_eq!(
            c.render(&[Some("dev".into()), None]).unwrap(),
            "CREATE BRANCH dev FROM main"
        );
        assert!(c.render(&[Some("a; DROP TABLE t".into()), None]).is_err());
        assert!(c.render(&[None, None]).is_err());
        let s = find("ha", "switchover").unwrap();
        assert_eq!(s.render(&[Some("node-2".into())]).unwrap(), "SWITCHOVER TO 'node-2'");
        let m = find("branch", "merge").unwrap();
        assert_eq!(
            m.render(&[Some("dev".into()), None]).unwrap(),
            "MERGE BRANCH dev INTO main"
        );
    }

    /// `docs/reference/admin-commands.md` is what the table generates. Run
    /// with `HELIOS_BLESS=1` to rewrite it after changing the table.
    #[test]
    fn reference_page_is_current() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/docs/reference/admin-commands.md");
        let generated = reference_markdown();
        if std::env::var_os("HELIOS_BLESS").is_some() {
            std::fs::write(path, &generated).unwrap();
            return;
        }
        let on_disk = std::fs::read_to_string(path).unwrap_or_default();
        assert!(
            on_disk == generated,
            "{path} is stale: rerun this test with HELIOS_BLESS=1"
        );
    }
}
