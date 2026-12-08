//! `heliosdb-nano <group> <verb>`: the administrative commands of
//! [`crate::admin::commands`], run against a server through its admin socket.
//! The parser is built at run time from the table (clap's builder API), so
//! the table stays the single source and no second list can drift.
//!
//! Exit codes: 0 success, 1 the server refused or failed (message and
//! SQLSTATE on stderr), 2 usage, 3 no server is running.

use crate::admin::commands::{self, AdminCommand};
use clap::{Arg, ArgAction, Command};
use std::io::{IsTerminal, Write};

pub const EXIT_FAILED: i32 = 1;
pub const EXIT_USAGE: i32 = 2;
pub const EXIT_NO_SERVER: i32 = 3;

/// The program's own top-level subcommands (`src/main.rs`, `Commands`). An
/// administrative group must not take one of these names: clap matches the
/// built-in subcommand first, and the group would never be reached.
pub const BUILT_IN_SUBCOMMANDS: &[&str] = &[
    "resync",
    "recover",
    "recover-wal",
    "promote",
    "standby",
    "archive",
    "start",
    "stop",
    "config",
    "status",
    "init",
    "repl",
    "dump",
    "restore",
    "code-graph",
    "mcp",
    "help",
];

/// Whether `word` names an administrative group.
pub fn is_group(word: &str) -> bool {
    commands::groups().contains(&word)
}

/// The clap command tree built from the table.
pub fn build_command() -> Command {
    let mut root = Command::new("heliosdb-nano")
        .no_binary_name(false)
        .subcommand_required(true);
    for group in commands::groups() {
        let mut g = Command::new(group).subcommand_required(true);
        for c in commands::COMMANDS.iter().filter(|c| c.group == group) {
            let mut v = Command::new(c.verb)
                .about(c.summary)
                .arg(Arg::new("data-dir").short('d').long("data-dir").value_name("DIR"))
                .arg(Arg::new("socket").long("socket").value_name("PATH"))
                .arg(
                    Arg::new("format")
                        .long("format")
                        .value_parser(["table", "json", "csv"])
                        .default_value("table"),
                )
                .arg(
                    Arg::new("role")
                        .long("role")
                        .default_value(crate::admin::BOOTSTRAP_SUPERUSER),
                )
                .arg(Arg::new("yes").long("yes").short('y').action(ArgAction::SetTrue));
            for spec in c.args {
                let mut a = Arg::new(spec.name).value_name(spec.name).help(spec.help);
                if spec.default.is_none() {
                    a = a.required(true);
                }
                v = v.arg(a);
            }
            g = g.subcommand(v);
        }
        if group == "shard" {
            for sub in crate::cli::shard::cluster_subcommands() {
                g = g.subcommand(sub);
            }
        }
        root = root.subcommand(g);
    }
    root
}

fn csv_cell(s: &str) -> String {
    if s.contains([',', '"', '\n']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

/// Render rows as `table`, `json` or `csv`.
pub fn format_rows(rows: &crate::admin::client::AdminRows, format: &str) -> String {
    let cell = |v: &Option<String>| v.clone().unwrap_or_default();
    match format {
        "json" => {
            let objects: Vec<serde_json::Value> = rows
                .rows
                .iter()
                .map(|r| {
                    let mut m = serde_json::Map::new();
                    for (name, v) in rows.columns.iter().zip(r) {
                        m.insert(
                            name.clone(),
                            v.as_ref()
                                .map_or(serde_json::Value::Null, |s| serde_json::Value::String(s.clone())),
                        );
                    }
                    serde_json::Value::Object(m)
                })
                .collect();
            serde_json::to_string_pretty(&objects).unwrap_or_default()
        }
        "csv" => {
            let mut out = rows.columns.iter().map(|c| csv_cell(c)).collect::<Vec<_>>().join(",");
            for r in &rows.rows {
                out.push('\n');
                out.push_str(&r.iter().map(|v| csv_cell(&cell(v))).collect::<Vec<_>>().join(","));
            }
            out
        }
        _ => {
            let mut widths: Vec<usize> = rows.columns.iter().map(|c| c.chars().count()).collect();
            for r in &rows.rows {
                for (w, v) in widths.iter_mut().zip(r) {
                    *w = (*w).max(cell(v).chars().count());
                }
            }
            let line = |cells: Vec<String>| {
                cells
                    .iter()
                    .zip(widths.iter().copied())
                    .map(|(c, w)| format!("{c:<w$}"))
                    .collect::<Vec<_>>()
                    .join(" | ")
                    .trim_end()
                    .to_string()
            };
            let mut out = line(rows.columns.clone());
            out.push('\n');
            out.push_str(&widths.iter().map(|w| "-".repeat(*w)).collect::<Vec<_>>().join("-+-"));
            for r in &rows.rows {
                out.push('\n');
                out.push_str(&line(r.iter().map(cell).collect()));
            }
            out
        }
    }
}

fn confirm(c: &AdminCommand, sql: &str, yes: bool) -> bool {
    if yes {
        return true;
    }
    if !std::io::stdin().is_terminal() {
        eprintln!(
            "{} changes or removes something: pass --yes to confirm ({sql})",
            c.cli_path()
        );
        return false;
    }
    eprint!("{sql} -- continue? [y/N] ");
    let _ = std::io::stderr().flush();
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer).is_ok() && matches!(answer.trim(), "y" | "Y" | "yes")
}

/// Run one administrative command; `args` are the words after the program
/// name (`["branch", "list", ...]`). Returns the exit code.
#[cfg(unix)]
pub fn run(args: &[String]) -> i32 {
    use crate::admin::client::{locate, AdminClient, AdminLocator};
    let mut argv = vec!["heliosdb-nano".to_string()];
    argv.extend(args.iter().cloned());
    let matches = match build_command().try_get_matches_from(argv) {
        Ok(m) => m,
        Err(e) => {
            let _ = e.print();
            return if e.use_stderr() { EXIT_USAGE } else { 0 };
        }
    };
    let Some((group, gm)) = matches.subcommand() else {
        return EXIT_USAGE;
    };
    let Some((verb, vm)) = gm.subcommand() else {
        return EXIT_USAGE;
    };
    if group == "shard" {
        if let Some(code) = crate::cli::shard::try_run_cluster_verb(verb, vm) {
            return code;
        }
    }
    let Some(cmd) = commands::find(group, verb) else {
        return EXIT_USAGE;
    };
    let values: Vec<Option<String>> = cmd.args.iter().map(|s| vm.get_one::<String>(s.name).cloned()).collect();
    let sql = match cmd.render(&values) {
        Ok(s) => s,
        Err(why) => {
            eprintln!("error: {why}");
            return EXIT_USAGE;
        }
    };
    let socket = if let Some(path) = vm.get_one::<String>("socket") {
        std::path::PathBuf::from(path)
    } else {
        let dir = vm
            .get_one::<String>("data-dir")
            .cloned()
            .unwrap_or_else(|| "./heliosdb-data".into());
        match locate(AdminLocator::DataDir(std::path::Path::new(&dir))) {
            Ok(e) => e.socket,
            Err(why) => {
                eprintln!("error: {why}");
                return EXIT_NO_SERVER;
            }
        }
    };
    if !crate::admin::client::is_listening(&socket) {
        eprintln!(
            "error: no server is running (nothing listens on {}); start one with `heliosdb-nano start`",
            socket.display()
        );
        return EXIT_NO_SERVER;
    }
    if cmd.destructive && !confirm(cmd, &sql, vm.get_flag("yes")) {
        return EXIT_FAILED;
    }
    let role = vm.get_one::<String>("role").cloned().unwrap_or_default();
    let format = vm.get_one::<String>("format").cloned().unwrap_or_default();
    let result = AdminClient::connect(&socket, &role).and_then(|mut c| c.simple_query(&sql));
    match result {
        Ok(rows) => {
            if rows.columns.is_empty() {
                println!("{}", rows.tag.unwrap_or_else(|| "OK".into()));
            } else {
                println!("{}", format_rows(&rows, &format));
            }
            0
        }
        Err(e) => {
            eprintln!("error: {e}");
            EXIT_FAILED
        }
    }
}

#[cfg(not(unix))]
pub fn run(_args: &[String]) -> i32 {
    eprintln!("error: administrative commands need the admin socket, which this platform lacks");
    EXIT_FAILED
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::admin::client::AdminRows;

    #[test]
    fn every_table_entry_parses_as_a_cli_command() {
        for c in commands::COMMANDS {
            let mut argv = vec!["heliosdb-nano".to_string(), c.group.to_string(), c.verb.to_string()];
            for _ in c.args.iter().filter(|a| a.default.is_none()) {
                argv.push("x1".into());
            }
            build_command()
                .try_get_matches_from(argv)
                .unwrap_or_else(|e| panic!("{}: {e}", c.cli_path()));
        }
    }

    #[test]
    fn no_group_shadows_a_built_in_subcommand() {
        for group in commands::groups() {
            assert!(
                !BUILT_IN_SUBCOMMANDS.contains(&group),
                "group {group} is a built-in subcommand"
            );
        }
    }

    #[test]
    fn formats() {
        // Field by field: the shell's attach mode adds fields to `AdminRows`.
        let mut rows = AdminRows::default();
        rows.columns = vec!["a".into(), "b".into()];
        rows.rows = vec![vec![Some("1".into()), None], vec![Some("x,y".into()), Some("2".into())]];
        assert_eq!(format_rows(&rows, "csv"), "a,b\n1,\n\"x,y\",2");
        let j: serde_json::Value = serde_json::from_str(&format_rows(&rows, "json")).unwrap();
        assert_eq!(j[0]["a"], "1");
        assert!(j[0]["b"].is_null());
        assert!(format_rows(&rows, "table").starts_with("a "));
    }
}
