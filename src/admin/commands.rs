//! The table of administrative commands: one entry per operation, each with
//! the SQL statement it sends and the CLI path (`heliosdb-nano <group> <verb>`).
//! The CLI parser (`cli::admin`) and the tests are generated from this table.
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

/// Every administrative command.
pub const COMMANDS: &[AdminCommand] = &[
    AdminCommand {
        group: "branch",
        verb: "list",
        summary: "List the database branches",
        sql: "SHOW BRANCHES",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "branch",
        verb: "create",
        summary: "Create a branch",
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
        sql: "DROP BRANCH {name}",
        args: &[NAME],
        destructive: true,
        offline: true,
    },
    AdminCommand {
        group: "ha",
        verb: "status",
        summary: "High-availability status",
        sql: "SHOW HA STATUS",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "topology",
        summary: "Cluster topology",
        sql: "SHOW TOPOLOGY",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "switchover-check",
        summary: "Check that a switchover could proceed",
        sql: "SWITCHOVER CHECK",
        args: &[],
        destructive: false,
        offline: false,
    },
    AdminCommand {
        group: "ha",
        verb: "switchover",
        summary: "Switch the primary role to a node",
        sql: "SWITCHOVER TO '{node}'",
        args: &[ArgSpec {
            name: "node",
            kind: ArgKind::Node,
            default: None,
            help: "node id or alias",
        }],
        destructive: true,
        offline: false,
    },
    AdminCommand {
        group: "maintenance",
        verb: "vacuum",
        summary: "Vacuum the database",
        sql: "VACUUM",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "maintenance",
        verb: "analyze",
        summary: "Refresh planner statistics",
        sql: "ANALYZE",
        args: &[],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "mv",
        verb: "refresh",
        summary: "Refresh a materialized view",
        sql: "REFRESH MATERIALIZED VIEW {name}",
        args: &[NAME],
        destructive: false,
        offline: true,
    },
    AdminCommand {
        group: "session",
        verb: "list",
        summary: "List the connections",
        sql: "SELECT * FROM pg_stat_activity",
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
                && value.chars().all(|c| {
                    c.is_ascii_alphanumeric() || c == '_' || (spec.kind == ArgKind::Node && c == '-')
                });
            if !ok {
                return Err(format!("argument <{}> has characters that are not allowed: {value:?}", spec.name));
            }
            sql = sql.replace(&format!("{{{}}}", spec.name), value);
        }
        Ok(sql)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_entry_has_all_its_spellings() {
        for c in COMMANDS {
            assert!(!c.sql.trim().is_empty(), "{} {}: no statement", c.group, c.verb);
            assert!(!c.summary.is_empty(), "{} {}: no summary", c.group, c.verb);
            for spec in c.args {
                assert!(c.sql.contains(&format!("{{{}}}", spec.name)), "{} {}: <{}> unused", c.group, c.verb, spec.name);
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
        assert_eq!(c.render(&[Some("dev".into()), None]).unwrap(), "CREATE BRANCH dev FROM main");
        assert!(c.render(&[Some("a; DROP TABLE t".into()), None]).is_err());
        assert!(c.render(&[None, None]).is_err());
        let s = find("ha", "switchover").unwrap();
        assert_eq!(s.render(&[Some("node-2".into())]).unwrap(), "SWITCHOVER TO 'node-2'");
    }
}
