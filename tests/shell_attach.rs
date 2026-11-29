//! The shell against a data directory: script mode runs backslash commands,
//! `--server-config` opens a data directory written with encryption at rest,
//! and a data directory a running server owns is attached to through the
//! server's admin socket (`--attach` / `--offline` decide when it is not).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

#[cfg(unix)]
#[path = "support/ports.rs"]
mod ports;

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

/// A server on a scratch data directory (`<root>/data`), trust on a private
/// loopback port, its admin socket inside the data directory.
#[cfg(unix)]
struct Server {
    child: std::process::Child,
    root: tempfile::TempDir,
}

#[cfg(unix)]
impl Server {
    fn start() -> Self {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let log = std::fs::File::create(root.path().join("server.log")).unwrap();
        let port = ports::free_port().to_string();
        let child = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
            .arg("start")
            .arg("--data-dir")
            .arg(&data)
            .args([
                "--listen",
                "127.0.0.1",
                "--port",
                &port,
                "--http-port",
                "0",
                "--auth",
                "trust",
            ])
            .env("RUST_LOG", "info")
            .env_remove("HELIOSDB_NANO_READY_FILE")
            .env_remove("HELIOSDB_PASSWORD")
            .stdin(Stdio::null())
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap();
        let server = Self { child, root };
        let socket = server.data().join(".s.hdb.admin");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(90);
        while std::os::unix::net::UnixStream::connect(&socket).is_err() {
            assert!(
                std::time::Instant::now() < deadline,
                "no admin socket at {}; log: {}",
                socket.display(),
                server.log()
            );
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        server
    }

    fn data(&self) -> std::path::PathBuf {
        self.root.path().join("data")
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.root.path().join("server.log")).unwrap_or_default()
    }

    /// `heliosdb-nano repl -d <data> <args>`.
    fn repl(&self, args: &[&str]) -> Run {
        let data = self.data();
        let mut all = vec!["repl", "-d", data.to_str().unwrap()];
        all.extend_from_slice(args);
        nano_env(self.root.path(), &all, &[], "")
    }
}

#[cfg(unix)]
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(unix)]
#[test]
fn a_script_attaches_to_the_server_that_owns_the_directory() {
    let server = Server::start();
    let run = server.repl(&[
        "-c",
        "CREATE TABLE attached_t (id INT PRIMARY KEY, note TEXT)",
        "-c",
        "INSERT INTO attached_t VALUES (1, 'one'), (2, 'two')",
        "-c",
        "SELECT id, note FROM attached_t ORDER BY id",
        "--format",
        "json",
    ]);
    assert_eq!(run.code, Some(0), "{}; log: {}", run.stderr, server.log());
    // The integer column comes back typed, not as text.
    assert!(run.stdout.contains("\"id\":1"), "{}", run.stdout);
    assert!(run.stdout.contains("\"note\":\"two\""), "{}", run.stdout);

    // The rows are the server's: a second attached run sees them.
    let run = server.repl(&["-c", "SELECT count(*) AS n FROM attached_t", "--format", "csv"]);
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    assert_eq!(run.stdout, "n\n2\n");
}

#[cfg(unix)]
#[test]
fn an_attached_script_says_what_it_is_attached_to_and_refuses_in_process_commands() {
    let server = Server::start();
    let run = server.repl(&["-c", "\\conninfo"]);
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    assert!(run.stdout.contains("attached"), "{}", run.stdout);
    assert!(run.stdout.contains(".s.hdb.admin"), "{}", run.stdout);

    let run = server.repl(&["-c", "\\stats"]);
    assert_eq!(run.code, Some(3), "{}", run.stderr);
    assert!(run.stderr.contains("--offline"), "{}", run.stderr);
}

#[cfg(unix)]
#[test]
fn an_attached_statement_error_exits_3() {
    let server = Server::start();
    let run = server.repl(&["-c", "SELECT * FROM no_such_table"]);
    assert_eq!(run.code, Some(3), "{}", run.stderr);
    assert_eq!(run.stdout, "");
}

#[cfg(unix)]
#[test]
fn offline_refuses_a_directory_a_server_owns() {
    let server = Server::start();
    let run = server.repl(&["--offline", "-c", "SELECT 1"]);
    assert_eq!(run.code, Some(2), "{}", run.stderr);
    assert!(run.stderr.contains("--offline"), "{}", run.stderr);
}

#[cfg(unix)]
#[test]
fn attach_refuses_a_directory_no_server_owns() {
    let directory = tempfile::tempdir().unwrap();
    let data = directory.path().join("data");
    let run = nano_env(
        directory.path(),
        &["repl", "-d", data.to_str().unwrap(), "--attach", "-c", "SELECT 1"],
        &[],
        "",
    );
    assert_eq!(run.code, Some(2), "{}", run.stderr);
    assert!(run.stderr.contains("--attach"), "{}", run.stderr);
    // Nothing was created in-process.
    assert!(!data.exists(), "--attach must not open the directory in-process");
}

#[cfg(unix)]
#[test]
fn a_role_that_needs_a_password_is_refused_with_a_reason() {
    let server = Server::start();
    let run = server.repl(&["--role", "nobody_here", "-c", "SELECT 1"]);
    assert_eq!(run.code, Some(2), "{}", run.stderr);
    assert!(run.stderr.contains("cannot attach"), "{}", run.stderr);
}
