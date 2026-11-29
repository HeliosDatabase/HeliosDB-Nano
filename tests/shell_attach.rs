//! The shell against a data directory: script mode runs backslash commands, and
//! `--server-config` opens a data directory written with encryption at rest.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

struct Run {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

/// Run `heliosdb-nano <args>` in `directory` with `env`, feeding `stdin`.
fn nano_env(directory: &Path, args: &[&str], env: &[(&str, &str)], stdin: &str) -> Run {
    let mut command = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"));
    command
        .args(args)
        .current_dir(directory)
        .env("RUST_LOG", "error")
        .env("NO_COLOR", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (key, value) in env {
        command.env(key, value);
    }
    let mut child = command.spawn().unwrap();
    {
        let mut input = child.stdin.take().unwrap();
        let _ = input.write_all(stdin.as_bytes());
    }
    let output = child.wait_with_output().unwrap();
    Run {
        code: output.status.code(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

#[test]
fn a_script_runs_backslash_commands_between_statements() {
    let directory = tempfile::tempdir().unwrap();
    let script = directory.path().join("script.sql");
    std::fs::write(
        &script,
        "CREATE TABLE shell_attach_t (id INT PRIMARY KEY);\n\\dt\nSELECT 1 AS a;\n\\q\nSELECT 2 AS b;\n",
    )
    .unwrap();
    let run = nano_env(
        directory.path(),
        &["repl", "--memory", "-f", script.to_str().unwrap(), "--format", "csv"],
        &[],
        "",
    );
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    assert!(
        run.stdout.contains("shell_attach_t"),
        "\\dt lists the table: {}",
        run.stdout
    );
    assert!(run.stdout.contains("a\n1\n"), "{}", run.stdout);
    // `\q` ends the script: the statement after it does not run.
    assert!(!run.stdout.contains("b\n2\n"), "{}", run.stdout);
}

#[test]
fn an_unknown_backslash_command_exits_3() {
    let directory = tempfile::tempdir().unwrap();
    let run = nano_env(
        directory.path(),
        &["repl", "--memory", "-c", "\\nosuchcommand"],
        &[],
        "",
    );
    assert_eq!(run.code, Some(3), "{}", run.stderr);
    assert!(run.stderr.contains("Unknown meta command"), "{}", run.stderr);
}

#[cfg(feature = "encryption")]
#[test]
fn server_config_opens_an_encrypted_directory_in_process() {
    use heliosdb_nano::{Config, EmbeddedDatabase};

    const KEY: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let var = "SHELL_ATTACH_REPL_KEY";
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let toml = root.path().join("server.toml");
    std::fs::write(
        &toml,
        format!("[encryption]\nenabled = true\n\n[encryption.key_source]\nEnvironment = \"{var}\"\n"),
    )
    .unwrap();

    std::env::set_var(var, KEY);
    {
        let mut config = Config::default();
        config.storage.memory_only = false;
        config.storage.path = Some(data.clone());
        config.encryption.enabled = true;
        config.encryption.key_source = heliosdb_nano::KeySource::Environment(var.to_string());
        let db = EmbeddedDatabase::with_config(config).unwrap();
        db.execute("CREATE TABLE secret (id INT PRIMARY KEY, note TEXT)")
            .unwrap();
        db.execute("INSERT INTO secret VALUES (1, 'kept')").unwrap();
    }

    let data_arg = data.to_str().unwrap();
    // Without the server configuration the error names the option.
    let run = nano_env(
        root.path(),
        &["repl", "-d", data_arg, "-c", "SELECT note FROM secret"],
        &[(var, KEY)],
        "",
    );
    assert_eq!(run.code, Some(2), "{}", run.stderr);
    assert!(run.stderr.contains("--server-config"), "{}", run.stderr);

    let run = nano_env(
        root.path(),
        &[
            "repl",
            "-d",
            data_arg,
            "--server-config",
            toml.to_str().unwrap(),
            "-c",
            "SELECT note FROM secret",
            "--format",
            "csv",
        ],
        &[(var, KEY)],
        "",
    );
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    assert_eq!(run.stdout, "note\nkept\n");
}

#[test]
fn server_config_conflicts_with_memory() {
    let directory = tempfile::tempdir().unwrap();
    let run = nano_env(
        directory.path(),
        &["repl", "--memory", "--server-config", "x.toml", "-c", "SELECT 1"],
        &[],
        "",
    );
    assert_ne!(run.code, Some(0), "{}", run.stderr);
}
