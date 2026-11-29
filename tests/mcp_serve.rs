#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
//! `heliosdb-nano mcp serve`: JSON-RPC 2.0 over stdin/stdout, the command the
//! README and `docs/llms.txt` give to `claude mcp add`.
#![cfg(feature = "mcp-endpoint")]

use std::io::Write;
use std::process::{Command, Stdio};

#[test]
fn mcp_serve_answers_tools_list_on_stdout() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    {
        let db = heliosdb_nano::EmbeddedDatabase::new(&data_dir).unwrap();
        db.execute("CREATE ROLE agent LOGIN").unwrap();
    }
    let mut child = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args(["mcp", "serve", "--data-dir"])
        .arg(&data_dir)
        .args(["--role", "agent"])
        .env("RUST_LOG", "info")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}\n")
        .unwrap();
    // stdin is closed: the server answers, then ends at EOF.
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "stderr: {stderr}");
    // Every stdout line is JSON-RPC: the logs (RUST_LOG=info) went to stderr.
    let lines: Vec<&str> = stdout.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(!lines.is_empty(), "no answer; stderr: {stderr}");
    for line in &lines {
        let value: serde_json::Value = serde_json::from_str(line).unwrap_or_else(|e| panic!("{e}: {line}"));
        assert_eq!(value["jsonrpc"], "2.0", "{line}");
    }
    let answer: serde_json::Value = serde_json::from_str(lines[lines.len() - 1]).unwrap();
    assert_eq!(answer["id"], 1, "{answer}");
    assert!(
        answer["result"]["tools"].as_array().is_some_and(|t| !t.is_empty()),
        "{answer}"
    );
}
