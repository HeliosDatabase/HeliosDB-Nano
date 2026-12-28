#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
#![cfg(unix)]

#[path = "support/ports.rs"]
mod ports;

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct ChildGuard(Option<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut c) = self.0.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn pg_exec_tcp(port: u16, sql: &str) {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    // StartupMessage
    let params = b"user\0postgres\0database\0postgres\0\0";
    let startup_len = u32::try_from(params.len() + 8).unwrap();
    let mut startup = startup_len.to_be_bytes().to_vec();
    startup.extend_from_slice(&196_608u32.to_be_bytes());
    startup.extend_from_slice(params);
    stream.write_all(&startup).unwrap();

    let read_until_ready = |s: &mut TcpStream| loop {
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).unwrap();
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        s.read_exact(&mut body).unwrap();
        assert_ne!(hdr[0], b'E', "PG error: {}", String::from_utf8_lossy(&body));
        if hdr[0] == b'Z' {
            break;
        }
    };
    read_until_ready(&mut stream);

    // Simple Query ('Q')
    let mut q = Vec::with_capacity(6 + sql.len());
    q.push(b'Q');
    let q_len = u32::try_from(5 + sql.len()).unwrap();
    q.extend_from_slice(&q_len.to_be_bytes());
    q.extend_from_slice(sql.as_bytes());
    q.push(0);
    stream.write_all(&q).unwrap();
    read_until_ready(&mut stream);

    // Terminate ('X')
    stream.write_all(&[b'X', 0, 0, 0, 4]).unwrap();
}

#[test]
fn memory_dump_on_shutdown_creates_fresh_dir_and_validates_writability() {
    let bin = env!("CARGO_BIN_EXE_heliosdb-nano");
    let dir = tempfile::tempdir().unwrap();

    // 1. Unwritable/invalid data_dir (parent is a regular file) must fail upfront.
    let blocker = dir.path().join("not_a_dir");
    fs::write(&blocker, b"file").unwrap();
    let bad_dir = blocker.join("child");
    let bad = Command::new(bin)
        .args([
            "start",
            "--memory",
            "--dump-on-shutdown",
            "--data-dir",
            bad_dir.to_str().unwrap(),
            "--port",
            "0",
            "--http-port",
            "0",
        ])
        .output()
        .unwrap();
    assert!(!bad.status.success(), "must fail upfront when dump dir cannot be created");

    // 2. Non-existent fresh directory under --memory --dump-on-shutdown is created
    //    and receives a valid shutdown_dump.heliodump on SIGTERM.
    let fresh_dir = dir.path().join("fresh_mem_dump");
    assert!(!fresh_dir.exists());
    let port = ports::free_port();
    let ready_file = dir.path().join("mem.ready");
    let child = Command::new(bin)
        .args([
            "start",
            "--memory",
            "--dump-on-shutdown",
            "--data-dir",
            fresh_dir.to_str().unwrap(),
            "--port",
            &port.to_string(),
            "--http-port",
            "0",
        ])
        .env("HELIOSDB_NANO_READY_FILE", &ready_file)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard(Some(child));

    let deadline = Instant::now() + Duration::from_secs(15);
    while !ready_file.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(ready_file.exists(), "memory server did not become ready");
    assert!(fresh_dir.is_dir(), "fresh dump directory must be created upfront");

    pg_exec_tcp(port, "CREATE TABLE mem_t (id INT PRIMARY KEY, v TEXT); INSERT INTO mem_t VALUES (7, 'ok');");

    let pid = guard.0.as_ref().unwrap().id();
    let kill_res = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .unwrap();
    assert!(kill_res.success());

    let status = guard.0.take().unwrap().wait().unwrap();
    assert!(status.success(), "clean shutdown with dump must exit 0, got {status:?}");

    let dump_path = fresh_dir.join("shutdown_dump.heliodump");
    assert!(dump_path.is_file(), "shutdown_dump.heliodump must exist");
    heliosdb_nano::cli::verify_dump_file(&dump_path).expect("shutdown dump must verify cleanly");
}

#[test]
fn sql_d_recovers_pending_redo_after_sigkill_of_durable_server() {
    let bin = env!("CARGO_BIN_EXE_heliosdb-nano");
    let dir = tempfile::tempdir().unwrap();
    let srv_dir = dir.path().join("durable_srv");
    let ready_file = dir.path().join("srv.ready");

    let child = Command::new(bin)
        .args([
            "start",
            "--data-dir",
            srv_dir.to_str().unwrap(),
            "--durable",
            "--port",
            "0",
            "--http-port",
            "0",
        ])
        .env("HELIOSDB_NANO_READY_FILE", &ready_file)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard(Some(child));

    let sock = heliosdb_nano::admin::socket::default_socket_path(&srv_dir);
    let deadline = Instant::now() + Duration::from_secs(15);
    while (!ready_file.exists() || !heliosdb_nano::admin::client::is_listening(&sock)) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        heliosdb_nano::admin::client::is_listening(&sock),
        "admin socket did not become ready"
    );

    {
        let mut client =
            heliosdb_nano::admin::client::AdminClient::connect(&sock, heliosdb_nano::admin::BOOTSTRAP_SUPERUSER)
                .unwrap();
        client
            .simple_query("CREATE TABLE crash_t (id INT PRIMARY KEY, note TEXT)")
            .unwrap();
        client
            .simple_query("INSERT INTO crash_t VALUES (1, 'before_sigkill')")
            .unwrap();
    }

    // Abruptly SIGKILL the durable server so committed data may reside only in <data_dir>/redo/.
    let mut child = guard.0.take().unwrap();
    let _ = child.kill();
    let _ = child.wait();
    assert!(srv_dir.join("redo").is_dir(), "durable server should create redo directory");

    let sql_out = Command::new(bin)
        .args([
            "sql",
            "-d",
            srv_dir.to_str().unwrap(),
            "-c",
            "SELECT id, note FROM crash_t",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(
        sql_out.status.success(),
        "sql -d failed: {}",
        String::from_utf8_lossy(&sql_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&sql_out.stdout);
    assert!(
        stdout.contains("1,before_sigkill"),
        "sql -d must replay redo and see committed row after SIGKILL; got:\n{stdout}"
    );
}

#[test]
fn start_fails_closed_on_unsupported_auth_or_incomplete_tls_config() {
    let bin = env!("CARGO_BIN_EXE_heliosdb-nano");
    let dir = tempfile::tempdir().unwrap();
    for (idx, toml_body) in [
        "[authentication]\nenabled = true\nmethod = \"jwt\"\n",
        "[authentication]\nusers_file = \"/etc/helios/users.json\"\n",
        "[authentication]\nenabled = true\nmethod = \"trust\"\n",
        "[server]\ntls_enabled = true\n",
    ]
    .iter()
    .enumerate()
    {
        let cfg_path = dir.path().join(format!("bad_{idx}.toml"));
        fs::write(&cfg_path, toml_body).unwrap();
        let out = Command::new(bin)
            .args([
                "start",
                "--memory",
                "--config",
                cfg_path.to_str().unwrap(),
                "--port",
                "0",
                "--http-port",
                "0",
            ])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "start must fail closed for config:\n{toml_body}"
        );
    }
}

#[test]
fn cli_dump_append_captures_only_modified_tables_across_invocations() {
    let bin = env!("CARGO_BIN_EXE_heliosdb-nano");
    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().join("db");
    let full_dump = dir.path().join("full.heliodump");
    let inc_dump = dir.path().join("inc.heliodump");

    let init_sql = Command::new(bin)
        .args([
            "sql",
            "-d",
            db_dir.to_str().unwrap(),
            "-c",
            "CREATE TABLE t1 (id INT PRIMARY KEY, v TEXT); INSERT INTO t1 VALUES (1, 'keep'); CREATE TABLE t2 (id INT PRIMARY KEY, v TEXT); INSERT INTO t2 VALUES (1, 'v1');",
        ])
        .output()
        .unwrap();
    assert!(
        init_sql.status.success(),
        "init sql failed: {}",
        String::from_utf8_lossy(&init_sql.stderr)
    );

    let full = Command::new(bin)
        .args([
            "dump",
            "-d",
            db_dir.to_str().unwrap(),
            "-o",
            full_dump.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        full.status.success(),
        "full dump failed: {}",
        String::from_utf8_lossy(&full.stderr)
    );

    let write_t2 = Command::new(bin)
        .args([
            "sql",
            "-d",
            db_dir.to_str().unwrap(),
            "-c",
            "INSERT INTO t2 VALUES (2, 'v2');",
        ])
        .output()
        .unwrap();
    assert!(
        write_t2.status.success(),
        "write t2 failed: {}",
        String::from_utf8_lossy(&write_t2.stderr)
    );

    let inc = Command::new(bin)
        .args([
            "dump",
            "-d",
            db_dir.to_str().unwrap(),
            "-o",
            inc_dump.to_str().unwrap(),
            "--append",
        ])
        .output()
        .unwrap();
    assert!(
        inc.status.success(),
        "dump --append failed: {}",
        String::from_utf8_lossy(&inc.stderr)
    );
    let layout = heliosdb_nano::storage::dump::verify_dump_file(&inc_dump).unwrap();
    assert_eq!(layout.tables, vec!["t2"]);

    let inc_again = Command::new(bin)
        .args([
            "dump",
            "-d",
            db_dir.to_str().unwrap(),
            "-o",
            inc_dump.to_str().unwrap(),
            "--append",
        ])
        .output()
        .unwrap();
    assert!(
        !inc_again.status.success(),
        "second dump --append with no new writes should fail"
    );
    let err = format!(
        "{}{}",
        String::from_utf8_lossy(&inc_again.stdout),
        String::from_utf8_lossy(&inc_again.stderr)
    );
    assert!(
        err.contains("No dirty tables to dump"),
        "expected 'No dirty tables to dump', got: {err}"
    );
}

fn run_cli_checked(bin: &str, args: &[&str], label: &str) -> std::process::Output {
    let out = Command::new(bin).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{label} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

fn run_sql_csv(bin: &str, db_dir: &std::path::Path, sql: &str) -> String {
    let out = run_cli_checked(
        bin,
        &["sql", "-d", db_dir.to_str().unwrap(), "-c", sql, "--format", "csv"],
        "sql csv",
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

#[test]
fn cli_dump_append_rejects_existing_full_dump_and_preserves_dirty_state() {
    let bin = env!("CARGO_BIN_EXE_heliosdb-nano");
    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().join("db");
    let full_dump = dir.path().join("full.heliodump");
    let inc_dump = dir.path().join("inc.heliodump");
    let restored_dir = dir.path().join("restored");
    let db_s = db_dir.to_str().unwrap();
    let full_s = full_dump.to_str().unwrap();
    let inc_s = inc_dump.to_str().unwrap();
    let rest_s = restored_dir.to_str().unwrap();

    run_cli_checked(
        bin,
        &[
            "sql",
            "-d",
            db_s,
            "-c",
            "CREATE TABLE t1 (id INT PRIMARY KEY, v TEXT); INSERT INTO t1 VALUES (1, 'keep'); CREATE TABLE t2 (id INT PRIMARY KEY, v TEXT); INSERT INTO t2 VALUES (1, 'v1'), (2, 'v2');",
        ],
        "init sql",
    );
    run_cli_checked(bin, &["dump", "-d", db_s, "-o", full_s], "full dump");
    let full_bytes_before = fs::read(&full_dump).unwrap();

    run_cli_checked(bin, &["sql", "-d", db_s, "-c", "INSERT INTO t2 VALUES (3, 'v3');"], "insert row 3");

    // Appending to an existing full dump must fail closed without mutating the full dump or baseline.
    let bad_append = Command::new(bin)
        .args(["dump", "-d", db_s, "-o", full_s, "--append"])
        .output()
        .unwrap();
    assert!(
        !bad_append.status.success(),
        "dump --append onto existing full dump must fail non-zero"
    );
    let bad_err = format!(
        "{}{}",
        String::from_utf8_lossy(&bad_append.stdout),
        String::from_utf8_lossy(&bad_append.stderr)
    );
    assert!(
        bad_err.contains("existing full dump"),
        "expected full-dump append refusal message, got: {bad_err}"
    );
    assert_eq!(
        fs::read(&full_dump).unwrap(),
        full_bytes_before,
        "full dump must remain untouched when --append is rejected"
    );

    // Dirty state must be preserved so a subsequent --append to an incremental path succeeds.
    run_cli_checked(bin, &["dump", "-d", db_s, "-o", inc_s, "--append"], "incremental append");
    let layout = heliosdb_nano::storage::dump::verify_dump_file(&inc_dump).unwrap();
    assert_eq!(layout.tables, vec!["t2"]);

    run_cli_checked(bin, &["restore", "-i", inc_s, "-t", rest_s], "restore incremental");
    let csv = run_sql_csv(bin, &restored_dir, "SELECT id, v FROM t2 ORDER BY id");
    assert!(
        csv.contains("3,v3"),
        "restored incremental dump must contain (3, 'v3'); got:\n{csv}"
    );
}

#[test]
fn cli_dump_multi_append_same_table_restores_across_modes() {
    let bin = env!("CARGO_BIN_EXE_heliosdb-nano");
    let dir = tempfile::tempdir().unwrap();
    let db_dir = dir.path().join("db");
    let full_dump = dir.path().join("full.heliodump");
    let inc_dump = dir.path().join("inc.heliodump");
    let db_s = db_dir.to_str().unwrap();
    let inc_s = inc_dump.to_str().unwrap();

    run_cli_checked(
        bin,
        &[
            "sql",
            "-d",
            db_s,
            "-c",
            "CREATE TABLE m (id INT PRIMARY KEY, v TEXT); INSERT INTO m VALUES (1, 'a'); CREATE TABLE other (id INT PRIMARY KEY, v TEXT); INSERT INTO other VALUES (10, 'x');",
        ],
        "init db",
    );
    run_cli_checked(bin, &["dump", "-d", db_s, "-o", full_dump.to_str().unwrap()], "full dump");

    // Append 1 (zstd): modify `m`
    run_cli_checked(bin, &["sql", "-d", db_s, "-c", "INSERT INTO m VALUES (2, 'b');"], "append 1 write");
    run_cli_checked(
        bin,
        &["dump", "-d", db_s, "-o", inc_s, "--append", "--compression", "zstd"],
        "append 1",
    );

    // Append 2 (none): modify `m` again
    run_cli_checked(
        bin,
        &["sql", "-d", db_s, "-c", "UPDATE m SET v = 'a_updated' WHERE id = 1; INSERT INTO m VALUES (3, 'c');"],
        "append 2 write",
    );
    run_cli_checked(
        bin,
        &["dump", "-d", db_s, "-o", inc_s, "--append", "--compression", "none"],
        "append 2",
    );

    run_cli_checked(bin, &["dump", "verify", inc_s], "dump verify");

    // Default restore, --clean (over stale table), and --if-not-exists must all succeed cleanly.
    let clean_dir = dir.path().join("rest_clean");
    run_cli_checked(
        bin,
        &[
            "sql",
            "-d",
            clean_dir.to_str().unwrap(),
            "-c",
            "CREATE TABLE m (id INT PRIMARY KEY, v TEXT); INSERT INTO m VALUES (99, 'stale');",
        ],
        "seed stale clean target",
    );

    for (name, extra_flag) in [
        ("rest_default", None),
        ("rest_clean", Some("--clean")),
        ("rest_if_not_exists", Some("--if-not-exists")),
    ] {
        let target = dir.path().join(name);
        let mut args = vec!["restore", "-i", inc_s, "-t", target.to_str().unwrap()];
        if let Some(flag) = extra_flag {
            args.push(flag);
        }
        run_cli_checked(bin, &args, name);
        let csv = run_sql_csv(bin, &target, "SELECT id, v FROM m ORDER BY id");
        assert!(
            csv.contains("1,a_updated") && csv.contains("2,b") && csv.contains("3,c") && !csv.contains("99,stale"),
            "{name} must recover complete final row set; got:\n{csv}"
        );
    }
}
