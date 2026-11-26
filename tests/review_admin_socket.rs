#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Review cases for the admin socket and the one rule for "may administer":
//! the routes the package's own tests do not drive.
//!
//! * every server-control form (`SWITCHOVER`, `SWITCHOVER CHECK`,
//!   `SET NODE ALIAS`, and the engine's `HA SWITCHOVER …` spellings) is
//!   refused on a trust TCP session in the extended protocol, inside a
//!   multi-statement simple query, behind a leading comment, in other letter
//!   case and inside a `DO` block — wherever an admin session of the same
//!   server is not refused for lack of privilege;
//! * the MySQL wire refuses the same statements;
//! * a real TLS session that logged in by SCRAM as a superuser is an admin
//!   session (listener `tls`, method `scram`), a TLS session of a role that
//!   is no superuser is not, and a TLS session under trust is not.

#![cfg(unix)]

#[path = "support/ports.rs"]
mod ports;

use heliosdb_nano::protocol::mysql::MySqlHandler;
use heliosdb_nano::protocol::postgres::timeouts::ConnectionTimeouts;
use heliosdb_nano::EmbeddedDatabase;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_postgres::{NoTls, SimpleQueryMessage};

const NOT_ADMIN: &str = "42501";

struct Server {
    child: Option<Child>,
    dir: tempfile::TempDir,
    data: PathBuf,
    port: u16,
    log: PathBuf,
    password: Option<String>,
}

impl Server {
    fn start(extra: &[&str], password: Option<&str>, tls: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let data = dir.path().join("data");
        let log = dir.path().join("server.log");
        let port = ports::free_port();
        let mut args: Vec<String> = extra.iter().map(|s| (*s).to_string()).collect();
        if tls {
            let cert = dir.path().join("server.crt");
            let key = dir.path().join("server.key");
            heliosdb_nano::protocol::postgres::CertificateManager::generate_self_signed(&cert, &key, "localhost")
                .unwrap();
            args.extend([
                "--tls-cert".to_string(),
                cert.to_str().unwrap().to_string(),
                "--tls-key".to_string(),
                key.to_str().unwrap().to_string(),
            ]);
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"));
        command
            .arg("start")
            .arg("--data-dir")
            .arg(&data)
            .args(["--listen", "127.0.0.1", "--port", &port.to_string(), "--http-port", "0"])
            .args(&args)
            .env("RUST_LOG", "info")
            .env_remove("HELIOSDB_NANO_READY_FILE")
            .env_remove("HELIOSDB_PASSWORD")
            .env_remove("HELIOSDB_PASSWORD_FILE")
            .stdin(Stdio::null())
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file));
        match password {
            Some(password) => {
                command
                    .args(["--auth", "scram-sha-256"])
                    .env("HELIOSDB_PASSWORD", password);
            }
            None => {
                command.args(["--auth", "trust"]);
            }
        }
        let child = command.spawn().unwrap();
        Self {
            child: Some(child),
            dir,
            data,
            port,
            log,
            password: password.map(str::to_string),
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn admin_socket(&self) -> PathBuf {
        self.data.join(".s.hdb.admin")
    }

    /// Plain TCP, waiting for the server.
    async fn tcp(&self, user: &str, password: Option<&str>) -> tokio_postgres::Client {
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            let mut config = tokio_postgres::Config::new();
            config
                .host("127.0.0.1")
                .port(self.port)
                .user(user)
                .dbname("postgres")
                .ssl_mode(tokio_postgres::config::SslMode::Disable)
                .connect_timeout(Duration::from_secs(3));
            if let Some(password) = password.or(self.password.as_deref()) {
                config.password(password);
            }
            match config.connect(NoTls).await {
                Ok((client, connection)) => {
                    tokio::spawn(connection);
                    return client;
                }
                Err(error) if Instant::now() > deadline => {
                    panic!("no connection on {}: {error}; log: {}", self.port, self.log())
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
    }

    /// TCP with an SSLRequest and a real TLS handshake, then the login.
    async fn tls(&self, user: &str, password: Option<&str>) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        stream.write_all(&[0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f]).await.unwrap();
        let mut answer = [0_u8; 1];
        stream.read_exact(&mut answer).await.unwrap();
        assert_eq!(answer[0], b'S', "the server offers TLS; log: {}", self.log());
        let provider = heliosdb_nano::protocol::tls_provider::pq_capable_provider(false);
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyCert))
            .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        let tls = connector
            .connect(ServerName::try_from("localhost").unwrap().to_owned(), stream)
            .await
            .unwrap();
        let mut config = tokio_postgres::Config::new();
        config
            .user(user)
            .dbname("postgres")
            .ssl_mode(tokio_postgres::config::SslMode::Disable);
        if let Some(password) = password {
            config.password(password);
        }
        let (client, connection) = config.connect_raw(tls, NoTls).await?;
        tokio::spawn(connection);
        Ok(client)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = &self.dir;
    }
}

#[derive(Debug)]
struct AcceptAnyCert;

impl ServerCertVerifier for AcceptAnyCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::ED25519,
        ]
    }
}

async fn unix_session(socket: &Path, user: &str, password: Option<&str>) -> tokio_postgres::Client {
    let stream = tokio::net::UnixStream::connect(socket).await.unwrap();
    let mut config = tokio_postgres::Config::new();
    config
        .user(user)
        .dbname("postgres")
        .ssl_mode(tokio_postgres::config::SslMode::Disable);
    if let Some(password) = password {
        config.password(password);
    }
    let (client, connection) = config.connect_raw(stream, NoTls).await.unwrap();
    tokio::spawn(connection);
    client
}

fn code_of(result: Result<(), tokio_postgres::Error>) -> (String, String) {
    match result {
        Ok(()) => ("ok".to_string(), String::new()),
        Err(error) => (
            error.code().map(|code| code.code().to_string()).unwrap_or_default(),
            error
                .as_db_error()
                .map_or_else(|| error.to_string(), |db| db.message().to_string()),
        ),
    }
}

async fn simple(client: &tokio_postgres::Client, sql: &str) -> (String, String) {
    code_of(client.simple_query(sql).await.map(|_| ()))
}

async fn extended(client: &tokio_postgres::Client, sql: &str) -> (String, String) {
    code_of(client.query(sql, &[]).await.map(|_| ()))
}

async fn arrival(client: &tokio_postgres::Client) -> (String, String) {
    let rows = client
        .simple_query("SELECT listener, auth_method FROM pg_stat_activity WHERE pid = pg_backend_pid()")
        .await
        .unwrap();
    rows.iter()
        .find_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some((
                row.get(0).unwrap_or("NULL").to_string(),
                row.get(1).unwrap_or("NULL").to_string(),
            )),
            _ => None,
        })
        .expect("this session's row")
}

/// The server-control statements, in the forms the package's tests do not
/// send.
const CONTROL_FORMS: [&str; 9] = [
    "SWITCHOVER CHECK TO 'no-such-standby'",
    "SWITCHOVER TO 'no-such-standby'",
    "SET NODE ALIAS 'spare' FOR 'no-such-node'",
    "HA SWITCHOVER TO 'no-such-standby'",
    "HA SWITCHOVER CHECK 'no-such-standby'",
    "switchover check to 'no-such-standby'",
    "set node alias 'spare' for 'no-such-node'",
    "/* proxy */ SET NODE ALIAS 'spare' FOR 'no-such-node'",
    "/* proxy */ HA SWITCHOVER TO 'no-such-standby'",
];

/// A non-admin answer is acceptable only when it is the 42501 refusal, or
/// when the admin session of the same server gets the very same non-privilege
/// answer (the form does not exist on that route at all). A success on the
/// non-admin session is always a defect.
fn judge(route: &str, sql: &str, outsider: &(String, String), admin: &(String, String), failures: &mut Vec<String>) {
    if outsider.0 == "ok" {
        failures.push(format!("{route}: `{sql}` SUCCEEDED for a non-admin session"));
    } else if outsider.0 != NOT_ADMIN && outsider.0 != admin.0 {
        failures.push(format!(
            "{route}: `{sql}` answered {} ({}) for a non-admin session, {} ({}) for the admin session",
            outsider.0, outsider.1, admin.0, admin.1
        ));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_spelling_and_route_of_server_control_is_refused_on_trust_tcp() {
    let server = Server::start(&[], None, false);
    let tcp = server.tcp("postgres", None).await;
    let admin = unix_session(&server.admin_socket(), "postgres", None).await;
    assert_eq!(arrival(&admin).await, ("admin".to_string(), "peer".to_string()));

    let mut failures = Vec::new();
    for sql in CONTROL_FORMS {
        let (outsider, owner) = (simple(&tcp, sql).await, simple(&admin, sql).await);
        judge("simple", sql, &outsider, &owner, &mut failures);
        let (outsider, owner) = (extended(&tcp, sql).await, extended(&admin, sql).await);
        judge("extended", sql, &outsider, &owner, &mut failures);
        // In a multi-statement simple query, after a harmless statement.
        let batch = format!("SELECT 1; {sql}");
        let (outsider, owner) = (simple(&tcp, &batch).await, simple(&admin, &batch).await);
        judge("batch", &batch, &outsider, &owner, &mut failures);
    }
    // A DO block runs its statements one by one.
    for sql in [
        "DO $$ BEGIN SET NODE ALIAS 'spare' FOR 'no-such-node'; END $$",
        "DO $$ BEGIN SWITCHOVER TO 'no-such-standby'; END $$",
        "DO $$ BEGIN HA SWITCHOVER TO 'no-such-standby'; END $$",
    ] {
        let (outsider, owner) = (simple(&tcp, sql).await, simple(&admin, sql).await);
        judge("do-block", sql, &outsider, &owner, &mut failures);
    }
    // The sessions are still usable.
    tcp.simple_query("SELECT 1").await.unwrap();
    admin.simple_query("SELECT 1").await.unwrap();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Log in on the MySQL wire of an in-memory database (that listener has no
/// login) and send each of `statements`; the failures to refuse with the
/// administrator refusal.
async fn mysql_refusals(statements: &[&str]) -> Vec<String> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (client, server) = tokio::io::duplex(1 << 20);
    tokio::spawn(async move {
        let _ = MySqlHandler::handle_connection_with_timeouts(db, server, 1, ConnectionTimeouts::disabled()).await;
    });
    let mut mysql = MySqlClient { stream: client };
    mysql.login().await;
    let mut failures = Vec::new();
    for sql in statements {
        let answer = mysql.send(sql).await;
        let text = String::from_utf8_lossy(&answer).to_string();
        if answer.first() != Some(&0xFF) {
            failures.push(format!("`{sql}` was not refused on the MySQL wire: {text:?}"));
        } else if !text.contains("needs an administrator session") {
            failures.push(format!(
                "`{sql}` failed on the MySQL wire, but not on privilege: {text:?}"
            ));
        }
        // Drain anything after a result set header so the next query starts clean.
        if answer.first().is_some_and(|b| *b != 0xFF && *b != 0x00) {
            mysql.drain_result().await;
        }
    }
    failures
}

/// The MySQL wire has no login: none of its sessions may switch over.
#[tokio::test]
async fn the_mysql_wire_refuses_switchover() {
    let failures = mysql_refusals(&[
        "SWITCHOVER TO 'no-such-standby'",
        "SWITCHOVER CHECK TO 'no-such-standby'",
        "HA SWITCHOVER TO 'no-such-standby'",
        "HA SWITCHOVER CHECK 'no-such-standby'",
    ])
    .await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// REVIEW: fails, see report. `SET NODE ALIAS` on the MySQL wire is answered
/// OK by that listener's blanket `SET` acknowledgement: it never reaches the
/// engine (nor the admin rule) and does nothing, yet the client is told it
/// succeeded. A session that may not administer must get the 42501 refusal.
#[tokio::test]
async fn the_mysql_wire_refuses_set_node_alias() {
    let failures = mysql_refusals(&["SET NODE ALIAS 'spare' FOR 'no-such-node'"]).await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

struct MySqlClient {
    stream: tokio::io::DuplexStream,
}

impl MySqlClient {
    async fn write_packet(&mut self, seq: u8, payload: &[u8]) {
        let len = payload.len();
        let header = [
            (len & 0xFF) as u8,
            ((len >> 8) & 0xFF) as u8,
            ((len >> 16) & 0xFF) as u8,
            seq,
        ];
        self.stream.write_all(&header).await.unwrap();
        self.stream.write_all(payload).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    async fn read_packet(&mut self) -> Vec<u8> {
        let mut header = [0_u8; 4];
        self.stream.read_exact(&mut header).await.unwrap();
        let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
        let mut payload = vec![0_u8; len];
        self.stream.read_exact(&mut payload).await.unwrap();
        payload
    }

    async fn login(&mut self) {
        let _greeting = self.read_packet().await;
        let mut packet = Vec::new();
        packet.extend_from_slice(&(0x0000_0200_u32 | 0x0000_8000).to_le_bytes());
        packet.extend_from_slice(&(1_u32 << 24).to_le_bytes());
        packet.push(45);
        packet.extend_from_slice(&[0_u8; 23]);
        packet.extend_from_slice(b"root");
        packet.push(0);
        packet.push(0);
        self.write_packet(1, &packet).await;
        let ok = self.read_packet().await;
        assert_eq!(ok[0], 0x00, "login");
    }

    async fn send(&mut self, sql: &str) -> Vec<u8> {
        let mut packet = vec![0x03];
        packet.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &packet).await;
        self.read_packet().await
    }

    /// Read until the final EOF of a text result set.
    async fn drain_result(&mut self) {
        let mut eofs = 0;
        while eofs < 2 {
            let packet = self.read_packet().await;
            if packet.first() == Some(&0xFE) && packet.len() < 9 {
                eofs += 1;
            }
            if packet.first() == Some(&0xFF) {
                return;
            }
        }
    }
}

/// Rule (b) end to end: TLS + SCRAM + superuser administers; TLS + SCRAM as a
/// role that is no superuser does not; plain TCP + SCRAM as the superuser
/// does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tls_scram_superuser_administers_and_nobody_else_on_tcp_does() {
    let server = Server::start(&[], Some("wire-secret"), true);
    // Wait for the server (plain TCP, SCRAM).
    let plain = server.tcp("postgres", None).await;
    assert_eq!(arrival(&plain).await, ("tcp".to_string(), "scram".to_string()));
    let owner = unix_session(&server.admin_socket(), "postgres", None).await;
    owner
        .batch_execute("CREATE ROLE ops LOGIN PASSWORD 'ops-secret'")
        .await
        .unwrap();

    let tls = server
        .tls("postgres", Some("wire-secret"))
        .await
        .unwrap_or_else(|error| panic!("TLS login: {error}; log: {}", server.log()));
    assert_eq!(arrival(&tls).await, ("tls".to_string(), "scram".to_string()));
    let mut failures = Vec::new();
    for sql in [
        "SWITCHOVER CHECK TO 'no-such-standby'",
        "SWITCHOVER TO 'no-such-standby'",
        "SET NODE ALIAS 'spare' FOR 'no-such-node'",
        "SELECT pg_promote(true, 5)",
    ] {
        let admin = simple(&tls, sql).await;
        if admin.0 == NOT_ADMIN {
            failures.push(format!("TLS+SCRAM superuser refused `{sql}`: {}", admin.1));
        }
        let outsider = simple(&plain, sql).await;
        if outsider.0 != NOT_ADMIN {
            failures.push(format!(
                "plain TCP+SCRAM answered `{sql}` with {} ({})",
                outsider.0, outsider.1
            ));
        }
    }
    // A role that is no superuser, over TLS with its password: catalog roles
    // with LOGIN PASSWORD may not log in on the wire yet; when it does, it
    // must be refused.
    if let Ok(ops) = server.tls("ops", Some("ops-secret")).await {
        assert_eq!(arrival(&ops).await.0, "tls");
        let answer = simple(&ops, "SWITCHOVER CHECK TO 'no-such-standby'").await;
        if answer.0 != NOT_ADMIN {
            failures.push(format!("TLS role ops answered {} ({})", answer.0, answer.1));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tls_session_under_trust_is_not_an_admin_session() {
    let server = Server::start(&[], None, true);
    drop(server.tcp("postgres", None).await);
    let tls = server
        .tls("postgres", None)
        .await
        .unwrap_or_else(|error| panic!("TLS login: {error}; log: {}", server.log()));
    assert_eq!(arrival(&tls).await, ("tls".to_string(), "trust".to_string()));
    for sql in [
        "SWITCHOVER CHECK TO 'no-such-standby'",
        "SELECT pg_promote(true, 5)",
        "SET NODE ALIAS 'spare' FOR 'no-such-node'",
    ] {
        let answer = simple(&tls, sql).await;
        assert_eq!(answer.0, NOT_ADMIN, "{sql}: {}", answer.1);
        assert!(answer.1.contains("authenticated by trust"), "{sql}: {}", answer.1);
    }
}
