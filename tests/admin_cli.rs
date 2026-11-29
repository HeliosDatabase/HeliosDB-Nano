#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! `heliosdb-nano <group> <verb>` against a running server's admin socket,
//! and its exit codes.
#![cfg(unix)]

#[path = "support/ports.rs"]
mod ports;

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
}

#[test]
fn no_server_gives_exit_code_3() {
    let dir = tempfile::tempdir().unwrap();
    let out = bin().args(["branch", "list", "-d"]).arg(dir.path()).output().unwrap();
    assert_eq!(out.status.code(), Some(3), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn bad_argument_gives_exit_code_2() {
    let dir = tempfile::tempdir().unwrap();
    let out = bin()
        .args(["branch", "create", "a;b", "-d"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
}

struct Server {
    child: Child,
    _dir: tempfile::TempDir,
}

impl Drop for Server {
    fn drop(&mut self) {
        // SAFETY: `kill` with a pid this test owns and a standard signal.
        unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) };
        let _ = self.child.wait();
    }
}

#[test]
fn commands_run_through_the_admin_socket() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let child = bin()
        .arg("start")
        .arg("--data-dir")
        .arg(&data)
        .args([
            "--listen",
            "127.0.0.1",
            "--port",
            &ports::free_port().to_string(),
            "--http-port",
            "0",
            "--auth",
            "trust",
        ])
        .env_remove("HELIOSDB_NANO_READY_FILE")
        .env_remove("HELIOSDB_PASSWORD")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _server = Server { child, _dir: dir };
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let out = bin().args(["branch", "list", "-d"]).arg(&data).output().unwrap();
        if out.status.success() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "server never answered: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        std::thread::sleep(Duration::from_millis(300));
    }
    let create = bin()
        .args(["branch", "create", "feat", "-d"])
        .arg(&data)
        .output()
        .unwrap();
    assert!(create.status.success(), "{}", String::from_utf8_lossy(&create.stderr));
    let list = bin()
        .args(["branch", "list", "--format", "json", "-d"])
        .arg(&data)
        .output()
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&list.stdout).unwrap();
    assert!(json.to_string().contains("feat"), "{json}");
    // A destructive command without a terminal needs --yes.
    let refused = bin()
        .args(["branch", "drop", "feat", "-d"])
        .arg(&data)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(refused.status.code(), Some(1));
    let dropped = bin()
        .args(["branch", "drop", "feat", "--yes", "-d"])
        .arg(&data)
        .output()
        .unwrap();
    assert!(dropped.status.success(), "{}", String::from_utf8_lossy(&dropped.stderr));
}
