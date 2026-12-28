#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

//! End-to-end CLI acceptance tests for fail-closed damaged redo recovery and
//! `heliosdb-nano start --accept-redo-loss` (R3 Decision (b)).

#[path = "support/ports.rs"]
mod ports;

use std::os::unix::fs::{FileExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;
use tokio_postgres::NoTls;

const SECTOR: usize = 4096;
const BLOCK_HEADER: usize = 24;

struct Server {
    child: Option<Child>,
    port: u16,
    log: PathBuf,
}

impl Server {
    fn spawn(data_dir: &Path, port: u16, log: &Path, extra: &[&str]) -> Self {
        let log_file = std::fs::OpenOptions::new().create(true).append(true).open(log).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"));
        command
            .arg("start")
            .arg("--data-dir")
            .arg(data_dir)
            .args([
                "--listen",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--http-port",
                "0",
                "--auth",
                "trust",
            ])
            .args(extra)
            .env("RUST_LOG", "info")
            .env_remove("HELIOSDB_NANO_READY_FILE")
            .env_remove("HELIOSDB_PASSWORD")
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file.try_clone().unwrap()))
            .stderr(Stdio::from(log_file));
        let child = command.spawn().unwrap();
        Self {
            child: Some(child),
            port,
            log: log.to_path_buf(),
        }
    }

    fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    async fn connect(&mut self) -> tokio_postgres::Client {
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            if let Some(child) = self.child.as_mut() {
                if let Some(status) = child.try_wait().unwrap() {
                    panic!("server exited early with {status}; log:\n{}", self.log_text());
                }
            }
            let mut config = tokio_postgres::Config::new();
            config
                .host("127.0.0.1")
                .port(self.port)
                .user("postgres")
                .dbname("postgres")
                .connect_timeout(Duration::from_secs(3));
            match config.connect(NoTls).await {
                Ok((client, connection)) => {
                    tokio::spawn(connection);
                    return client;
                }
                Err(_) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(error) => {
                    panic!(
                        "timed out connecting on {}: {error}; log:\n{}",
                        self.port,
                        self.log_text()
                    );
                }
            }
        }
    }

    fn stop_clean(&mut self) {
        if let Some(mut child) = self.child.take() {
            // SAFETY: `kill` with a child PID owned by this test and standard `SIGTERM`.
            unsafe { libc::kill(child.id().cast_signed(), libc::SIGTERM) };
            let deadline = Instant::now() + Duration::from_secs(30);
            while Instant::now() < deadline {
                if child.try_wait().unwrap().is_some() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            let _ = child.kill();
            let _ = child.wait();
            panic!("server did not stop on SIGTERM; log:\n{}", self.log_text());
        }
    }

    fn kill_crash(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill_crash();
    }
}

struct RawLog {
    dir: PathBuf,
    blocks_per_segment: u64,
    start: u64,
}

impl RawLog {
    fn open(data_dir: &Path) -> Self {
        let dir = data_dir.join("redo");
        let meta = std::fs::read(dir.join("redo.meta")).unwrap();
        let word = |at: usize| u64::from_le_bytes(meta[at..at + 8].try_into().unwrap());
        let newest = if word(8) > word(SECTOR + 8) { 0 } else { SECTOR };
        Self {
            dir,
            blocks_per_segment: word(newest + 40) / SECTOR as u64,
            start: word(newest + 24),
        }
    }

    fn blocks(&self) -> u64 {
        self.blocks_per_segment * 4
    }

    fn at(&self, block: u64) -> (PathBuf, usize) {
        let place = block % self.blocks();
        let file = self.dir.join(format!("redo_{}.seg", place / self.blocks_per_segment));
        (file, usize::try_from(place % self.blocks_per_segment).unwrap() * SECTOR)
    }

    fn read(&self, block: u64) -> Option<Vec<u8>> {
        let (file, at) = self.at(block);
        std::fs::read(file).ok()?.get(at..at + SECTOR).map(<[u8]>::to_vec)
    }

    fn number(&self, block: u64) -> Option<u64> {
        let raw = self.read(block)?;
        let len = usize::from(u16::from_le_bytes(raw[20..22].try_into().unwrap()));
        let valid = raw[..4] == 0x4844_524C_u32.to_le_bytes()
            && len > 0
            && len <= SECTOR - BLOCK_HEADER
            && crc32fast::hash(&raw[8..BLOCK_HEADER + len]).to_le_bytes() == raw[4..8];
        valid.then(|| u64::from_le_bytes(raw[8..16].try_into().unwrap()))
    }

    fn end(&self) -> u64 {
        (self.start..u64::MAX)
            .find(|&block| self.number(block) != Some(block))
            .unwrap()
    }

    fn wipe(&self, block: u64) {
        let (file, at) = self.at(block);
        let file = std::fs::OpenOptions::new().write(true).open(file).unwrap();
        file.write_all_at(&[0; SECTOR], at as u64).unwrap();
    }
}

fn dir_snapshot(path: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    fn collect(path: &Path, into: &mut Vec<(PathBuf, Vec<u8>)>) {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap().path();
            let meta = std::fs::symlink_metadata(&entry).unwrap();
            if meta.is_dir() {
                collect(&entry, into);
            } else if meta.is_file() {
                into.push((entry.clone(), std::fs::read(&entry).unwrap()));
            } else {
                // Non-regular entries (such as `.s.PGSQL.<port>` left after SIGKILL) have no byte stream.
                into.push((entry, Vec::new()));
            }
        }
    }
    let mut files = Vec::new();
    collect(path, &mut files);
    files.sort();
    files
}

#[tokio::test]
async fn start_refuses_damaged_redo_unchanged_until_accept_redo_loss() {
    let root = TempDir::new().unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let data_dir = root.path().join("data");
    let log_path = root.path().join("server.log");
    let port = ports::free_port();

    // 1. Seed durable baseline table & row and shut down cleanly so it is checkpointed.
    {
        let mut srv = Server::spawn(&data_dir, port, &log_path, &["--durable"]);
        let client = srv.connect().await;
        client
            .batch_execute(
                "CREATE TABLE kept (id INT PRIMARY KEY, body TEXT);
                 INSERT INTO kept VALUES (0, 'checkpointed');",
            )
            .await
            .unwrap();
        drop(client);
        srv.stop_clean();
    }

    // 2. Write 10 durable commits without checkpointing, then simulate crash (SIGKILL).
    {
        let mut srv = Server::spawn(&data_dir, port, &log_path, &["--durable"]);
        let client = srv.connect().await;
        for id in 1..=10 {
            client
                .execute("INSERT INTO kept VALUES ($1, 'uncheckpointed')", &[&id])
                .await
                .unwrap();
        }
        drop(client);
        srv.kill_crash();
    }

    // 3. Create a mid-log gap before later valid writes.
    let raw_log = RawLog::open(&data_dir);
    assert!(
        raw_log.end() >= raw_log.start + 6,
        "expected >=6 redo blocks, got start={} end={}",
        raw_log.start,
        raw_log.end()
    );
    raw_log.wipe(raw_log.start + 4);

    // 4. `start` without `--accept-redo-loss` must refuse and leave every byte untouched.
    let before = dir_snapshot(&data_dir);
    let refused = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .arg("start")
        .arg("--data-dir")
        .arg(&data_dir)
        .args([
            "--listen",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--http-port",
            "0",
            "--auth",
            "trust",
        ])
        .env_remove("HELIOSDB_NANO_READY_FILE")
        .env_remove("HELIOSDB_PASSWORD")
        .output()
        .unwrap();
    assert!(
        !refused.status.success(),
        "damaged redo start without --accept-redo-loss must fail"
    );
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("the redo log of"), "stderr: {stderr}");
    assert!(stderr.contains("Nothing was changed"), "stderr: {stderr}");
    assert!(stderr.contains("--accept-redo-loss"), "stderr: {stderr}");
    assert_eq!(
        dir_snapshot(&data_dir),
        before,
        "refused CLI start must leave data directory byte-for-byte unchanged"
    );

    // 5. `start --accept-redo-loss` opens, keeps pre-damage committed data, and accepts writes.
    let expected_kept: Vec<i32>;
    {
        let mut srv = Server::spawn(&data_dir, port, &log_path, &["--accept-redo-loss"]);
        let client = srv.connect().await;
        let rows = client.query("SELECT id FROM kept ORDER BY id", &[]).await.unwrap();
        let ids: Vec<i32> = rows.into_iter().map(|r| r.get(0)).collect();
        assert!(
            ids.contains(&0) && ids.len() < 11,
            "expected checkpointed row 0 + pre-gap rows only, got {ids:?}"
        );
        client
            .execute("INSERT INTO kept VALUES (50, 'after-accept')", &[])
            .await
            .unwrap();
        expected_kept = ids.into_iter().chain(std::iter::once(50)).collect();
        drop(client);
        srv.stop_clean();
    }

    // 6. A subsequent `start` WITHOUT `--accept-redo-loss` succeeds and sees all kept + new rows.
    {
        let mut srv = Server::spawn(&data_dir, port, &log_path, &[]);
        let client = srv.connect().await;
        let rows = client.query("SELECT id FROM kept ORDER BY id", &[]).await.unwrap();
        let ids: Vec<i32> = rows.into_iter().map(|r| r.get(0)).collect();
        assert_eq!(ids, expected_kept);
        drop(client);
        srv.stop_clean();
    }
}

async fn seed_and_crash_with_ten_rows(data_dir: &Path, port: u16, log_path: &Path) {
    {
        let mut srv = Server::spawn(data_dir, port, log_path, &["--durable"]);
        let client = srv.connect().await;
        client
            .batch_execute(
                "CREATE TABLE kept (id INT PRIMARY KEY, body TEXT);
                 INSERT INTO kept VALUES (0, 'checkpointed');",
            )
            .await
            .unwrap();
        drop(client);
        srv.stop_clean();
    }
    {
        let mut srv = Server::spawn(data_dir, port, log_path, &["--durable"]);
        let client = srv.connect().await;
        for id in 1..=10 {
            client
                .execute("INSERT INTO kept VALUES ($1, 'uncheckpointed')", &[&id])
                .await
                .unwrap();
        }
        drop(client);
        srv.kill_crash();
    }
}

fn run_sql_cli(data_dir: &Path, extra: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .arg("sql")
        .arg("-d")
        .arg(data_dir)
        .args(extra)
        .env("RUST_LOG", "error")
        .env("NO_COLOR", "1")
        .env_remove("HELIOSDB_NANO_READY_FILE")
        .env_remove("HELIOSDB_PASSWORD")
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

#[tokio::test]
async fn sql_replays_valid_redo_after_durable_sigkill() {
    let root = TempDir::new().unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let data_dir = root.path().join("data");
    let log_path = root.path().join("server.log");
    let port = ports::free_port();

    seed_and_crash_with_ten_rows(&data_dir, port, &log_path).await;

    let query_out = run_sql_cli(
        &data_dir,
        &["-c", "SELECT id FROM kept ORDER BY id", "--format", "json"],
    );
    let stderr = String::from_utf8_lossy(&query_out.stderr);
    let stdout = String::from_utf8_lossy(&query_out.stdout);
    assert_eq!(query_out.status.code(), Some(0), "stderr: {stderr}");
    assert!(stderr.is_empty(), "expected empty stderr, got: {stderr}");
    let expected_json = "[{\"id\":0},{\"id\":1},{\"id\":2},{\"id\":3},{\"id\":4},{\"id\":5},{\"id\":6},{\"id\":7},{\"id\":8},{\"id\":9},{\"id\":10}]\n";
    assert_eq!(stdout, expected_json);

    let insert_out = run_sql_cli(&data_dir, &["-c", "INSERT INTO kept VALUES (50, 'from-sql')"]);
    assert_eq!(
        insert_out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&insert_out.stderr)
    );

    let mut srv = Server::spawn(&data_dir, port, &log_path, &[]);
    let client = srv.connect().await;
    let rows = client.query("SELECT id FROM kept ORDER BY id", &[]).await.unwrap();
    let ids: Vec<i32> = rows.into_iter().map(|r| r.get(0)).collect();
    let mut expected: Vec<i32> = (0..=10).collect();
    expected.push(50);
    assert_eq!(ids, expected);
    drop(client);
    srv.stop_clean();
}

#[tokio::test]
async fn sql_refuses_damaged_redo_unchanged() {
    let root = TempDir::new().unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let data_dir = root.path().join("data");
    let log_path = root.path().join("server.log");
    let port = ports::free_port();

    seed_and_crash_with_ten_rows(&data_dir, port, &log_path).await;

    let raw_log = RawLog::open(&data_dir);
    assert!(
        raw_log.end() >= raw_log.start + 6,
        "expected >=6 redo blocks, got start={} end={}",
        raw_log.start,
        raw_log.end()
    );
    raw_log.wipe(raw_log.start + 4);

    let before = dir_snapshot(&data_dir);
    let refused = run_sql_cli(&data_dir, &["-c", "SELECT id FROM kept ORDER BY id"]);
    assert!(!refused.status.success(), "damaged redo sql -d must fail");
    assert_eq!(refused.status.code(), Some(2));
    assert!(
        refused.stdout.is_empty(),
        "expected empty stdout, got: {}",
        String::from_utf8_lossy(&refused.stdout)
    );
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("cannot open the database"), "stderr: {stderr}");
    assert!(stderr.contains("the redo log of"), "stderr: {stderr}");
    assert!(stderr.contains("Nothing was changed"), "stderr: {stderr}");
    assert!(stderr.contains("--accept-redo-loss"), "stderr: {stderr}");
    assert_eq!(
        dir_snapshot(&data_dir),
        before,
        "refused CLI sql -d must leave data directory byte-for-byte unchanged"
    );

    // Accepting loss with `start --accept-redo-loss` repairs the log so `sql -d` succeeds after.
    {
        let mut srv = Server::spawn(&data_dir, port, &log_path, &["--accept-redo-loss"]);
        let _client = srv.connect().await;
        srv.stop_clean();
    }
    let after_accept = run_sql_cli(
        &data_dir,
        &["-c", "SELECT id FROM kept ORDER BY id", "--format", "json"],
    );
    assert_eq!(
        after_accept.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&after_accept.stderr)
    );
    let stdout = String::from_utf8_lossy(&after_accept.stdout);
    assert!(stdout.contains("{\"id\":0}"), "stdout: {stdout}");
}

#[cfg(feature = "encryption")]
#[tokio::test]
async fn encrypted_durable_kek_rotation_sigkill_recovers_with_new_key_and_refuses_old_key() {
    let root = TempDir::new().unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let data_dir = root.path().join("data");
    let backups_dir = root.path().join("backups");
    std::fs::create_dir_all(&backups_dir).unwrap();
    let log_path = root.path().join("server.log");
    let port = ports::free_port();

    let k1_path = root.path().join("k1.key");
    let k2_path = root.path().join("k2.key");
    std::fs::write(&k1_path, [0x41u8; 32]).unwrap();
    std::fs::set_permissions(&k1_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::write(&k2_path, [0x42u8; 32]).unwrap();
    std::fs::set_permissions(&k2_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let toml1 = root.path().join("c1.toml");
    let toml2 = root.path().join("c2.toml");
    let write_cfg = |cfg_path: &Path, key_path: &Path| {
        let body = format!(
            "[encryption]\nenabled = true\n\n[encryption.key_source]\nFile = \"{}\"\n\n[dump]\ndump_dir = \"{}\"\n",
            key_path.display(),
            backups_dir.display()
        );
        std::fs::write(cfg_path, body).unwrap();
    };
    write_cfg(&toml1, &k1_path);
    write_cfg(&toml2, &k2_path);

    {
        let mut srv = Server::spawn(
            &data_dir,
            port,
            &log_path,
            &["-c", toml1.to_str().unwrap(), "--durable"],
        );
        let client = srv.connect().await;
        client
            .batch_execute(
                "CREATE TABLE metrics (id INT PRIMARY KEY, f DOUBLE PRECISION, note TEXT);
                 INSERT INTO metrics SELECT g, g::double precision, 'row' FROM generate_series(1, 200) AS g;",
            )
            .await
            .unwrap();

        let admin_stream = tokio::net::UnixStream::connect(data_dir.join(".s.hdb.admin"))
            .await
            .unwrap();
        let mut admin_cfg = tokio_postgres::Config::new();
        admin_cfg
            .user("postgres")
            .dbname("postgres")
            .ssl_mode(tokio_postgres::config::SslMode::Disable);
        let (admin_client, admin_conn) = admin_cfg.connect_raw(admin_stream, NoTls).await.unwrap();
        tokio::spawn(admin_conn);

        admin_client
            .batch_execute(&format!(
                "ALTER SYSTEM ROTATE DATA KEY;
                 ALTER SYSTEM ROTATE KEY ENCRYPTION KEY TO FILE '{}';",
                k2_path.display()
            ))
            .await
            .unwrap();
        drop(admin_client);

        client
            .execute("UPDATE metrics SET f = 0.0 WHERE id = 150", &[])
            .await
            .unwrap();
        drop(client);
        srv.kill_crash();
    }

    // Old key must be refused cleanly without mutating the crashed directory.
    let before_refusal = dir_snapshot(&data_dir);
    let refused = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .arg("start")
        .arg("--data-dir")
        .arg(&data_dir)
        .args([
            "--listen",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--http-port",
            "0",
            "--auth",
            "trust",
            "-c",
            toml1.to_str().unwrap(),
            "--durable",
        ])
        .env_remove("HELIOSDB_NANO_READY_FILE")
        .env_remove("HELIOSDB_PASSWORD")
        .output()
        .unwrap();
    assert!(
        !refused.status.success(),
        "restarting with retired k1.key after KEK rotation + SIGKILL must fail"
    );
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("does not match this database") || stderr.contains("encryption"),
        "stderr: {stderr}"
    );
    assert_eq!(
        dir_snapshot(&data_dir),
        before_refusal,
        "refused retired-key open must leave crashed data directory unchanged"
    );

    // Unlink retired k1.key, restart with k2.key --durable, verify data + backup + live restore.
    std::fs::remove_file(&k1_path).unwrap();
    {
        let mut srv = Server::spawn(
            &data_dir,
            port,
            &log_path,
            &["-c", toml2.to_str().unwrap(), "--durable"],
        );
        let client = srv.connect().await;
        let count_row = client.query_one("SELECT COUNT(*) FROM metrics", &[]).await.unwrap();
        let count: i64 = count_row.get(0);
        assert_eq!(count, 200);
        let updated = client
            .query_one("SELECT f FROM metrics WHERE id = 150", &[])
            .await
            .unwrap();
        let f_val: f64 = updated.get(0);
        assert_eq!(f_val, 0.0);

        let admin_stream = tokio::net::UnixStream::connect(data_dir.join(".s.hdb.admin"))
            .await
            .unwrap();
        let mut admin_cfg = tokio_postgres::Config::new();
        admin_cfg
            .user("postgres")
            .dbname("postgres")
            .ssl_mode(tokio_postgres::config::SslMode::Disable);
        let (admin_client, admin_conn) = admin_cfg.connect_raw(admin_stream, NoTls).await.unwrap();
        tokio::spawn(admin_conn);

        admin_client
            .execute("BACKUP DATABASE TO 'after_crash.heliodump'", &[])
            .await
            .unwrap();
        admin_client
            .execute(
                "RESTORE DATABASE FROM 'after_crash.heliodump' WITH (as_branch = 'b_after')",
                &[],
            )
            .await
            .unwrap();
        admin_client.execute("USE BRANCH b_after", &[]).await.unwrap();
        let branch_row = admin_client
            .query_one("SELECT f FROM metrics WHERE id = 150", &[])
            .await
            .unwrap();
        let branch_f: f64 = branch_row.get(0);
        assert_eq!(branch_f, 0.0);
        drop(admin_client);
        drop(client);
        srv.stop_clean();
    }
}
