//! The client side of the admin socket, for this program's own commands.
//!
//! [`locate`] finds the admin socket of the server that owns a data
//! directory (or that a PID file names) and says whether a server listens on
//! it. [`AdminClient`] is a small blocking PostgreSQL-wire client for that
//! socket: it logs in the way the socket's owner does — as a role, without a
//! password, the peer check being the authentication — and runs simple
//! queries, with every value as text. [`live_status`] is what
//! `heliosdb-nano status` asks a running server.
//!
//! The client frames its own messages: the crate's wire codec
//! (`protocol::postgres::messages`) parses what a client sends and encodes
//! what a server answers, which is the opposite half. A login that needs a
//! password is reported as such, not attempted.

use super::socket::default_socket_path;
use super::BOOTSTRAP_SUPERUSER;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// How long the client waits for the server on connect, read and write.
pub const ADMIN_CLIENT_TIMEOUT: Duration = Duration::from_secs(5);

/// An admin socket and whether a server answers on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminEndpoint {
    /// The socket's path.
    pub socket: PathBuf,
    /// A server is listening on it now.
    pub listening: bool,
}

/// What names the server whose admin socket is wanted.
#[derive(Clone, Copy, Debug)]
pub enum AdminLocator<'a> {
    /// The server's data directory: the socket is inside it unless the
    /// server was started with another `--admin-socket`.
    DataDir(&'a Path),
    /// The server's PID file.
    PidFile(&'a Path),
    /// The server's process id.
    Pid(i32),
}

/// Why no admin socket could be named for a server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotLocated(pub String);

impl std::fmt::Display for NotLocated {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NotLocated {}

/// The admin socket of the server `locator` names, and whether a server is
/// listening on it. From a data directory the answer is the socket inside
/// it. From a PID file or a process id the server's command line is read
/// (`/proc`, Linux): its `--admin-socket`, or else its `--data-dir`.
pub fn locate(locator: AdminLocator<'_>) -> Result<AdminEndpoint, NotLocated> {
    let socket = match locator {
        AdminLocator::DataDir(data_dir) => default_socket_path(data_dir),
        AdminLocator::PidFile(pid_file) => {
            let text = std::fs::read_to_string(pid_file)
                .map_err(|error| NotLocated(format!("the PID file {} cannot be read: {error}", pid_file.display())))?;
            let pid = text
                .trim()
                .parse::<i32>()
                .map_err(|_| NotLocated(format!("the PID file {} holds no process id", pid_file.display())))?;
            socket_of_process(pid)?
        }
        AdminLocator::Pid(pid) => socket_of_process(pid)?,
    };
    let listening = is_listening(&socket);
    Ok(AdminEndpoint { socket, listening })
}

/// Whether a server accepts connections on the socket at `path`.
pub fn is_listening(path: &Path) -> bool {
    #[cfg(unix)]
    {
        std::os::unix::net::UnixStream::connect(path).is_ok()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        false
    }
}

/// The admin socket a server process was started with, from its command
/// line.
fn socket_of_process(pid: i32) -> Result<PathBuf, NotLocated> {
    let proc_dir = PathBuf::from(format!("/proc/{pid}"));
    let raw = std::fs::read(proc_dir.join("cmdline")).map_err(|error| {
        NotLocated(format!(
            "the command line of process {pid} cannot be read ({error}); name the server's data directory with \
             --data-dir"
        ))
    })?;
    let arguments: Vec<String> = raw
        .split(|byte| *byte == 0)
        .filter(|argument| !argument.is_empty())
        .map(|argument| String::from_utf8_lossy(argument).into_owned())
        .collect();
    let working_dir = std::fs::read_link(proc_dir.join("cwd")).ok();
    socket_from_arguments(&arguments, working_dir.as_deref()).map_err(NotLocated)
}

/// The admin socket a server started with `arguments` in `working_dir`
/// listens on.
pub fn socket_from_arguments(arguments: &[String], working_dir: Option<&Path>) -> Result<PathBuf, String> {
    let value_of = |long: &str, short: Option<&str>| -> Option<String> {
        let mut found = None;
        let mut iter = arguments.iter();
        while let Some(argument) = iter.next() {
            if argument == long || short.is_some_and(|short| argument == short) {
                found = iter.next().cloned();
            } else if let Some(value) = argument.strip_prefix(long).and_then(|rest| rest.strip_prefix('=')) {
                found = Some(value.to_string());
            }
        }
        found
    };
    let resolve = |path: &str| -> PathBuf {
        let path = Path::new(path);
        match working_dir {
            Some(dir) if path.is_relative() => dir.join(path),
            _ => path.to_path_buf(),
        }
    };
    match value_of("--admin-socket", None) {
        Some(value) if value.eq_ignore_ascii_case(super::socket::ADMIN_SOCKET_OFF) => {
            return Err("the server was started with --admin-socket off".to_string())
        }
        Some(value) if !value.is_empty() => return Ok(resolve(&value)),
        _ => {}
    }
    match value_of("--data-dir", Some("-d")) {
        Some(data_dir) => Ok(resolve(&data_dir).join(super::socket::ADMIN_SOCKET_FILE)),
        None => Err(
            "the server's command line names no data directory (an in-memory server, or one configured by a file); \
             name it with --data-dir"
                .to_string(),
        ),
    }
}

/// What went wrong talking to a server on its admin socket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminClientError {
    /// The socket could not be reached, or the connection broke.
    Io(String),
    /// The server sent something this client does not understand.
    Protocol(String),
    /// The server asked for a password, which this client does not send.
    PasswordRequired { role: String },
    /// The server answered an error.
    Server {
        severity: String,
        sqlstate: String,
        message: String,
    },
}

impl std::fmt::Display for AdminClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(why) => write!(f, "the admin socket cannot be used: {why}"),
            Self::Protocol(why) => write!(f, "unexpected answer on the admin socket: {why}"),
            Self::PasswordRequired { role } => write!(
                f,
                "the admin socket asked role \"{role}\" for a password: only role \"{BOOTSTRAP_SUPERUSER}\" from the \
                 account that runs the server logs in without one"
            ),
            Self::Server {
                severity,
                sqlstate,
                message,
            } => write!(f, "{severity}: {message} (SQLSTATE {sqlstate})"),
        }
    }
}

impl std::error::Error for AdminClientError {}

impl AdminClientError {
    /// The SQLSTATE of an error the server answered.
    pub fn sqlstate(&self) -> Option<&str> {
        match self {
            Self::Server { sqlstate, .. } => Some(sqlstate),
            _ => None,
        }
    }
}

/// The rows of one statement, every value as the text the server sent.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AdminRows {
    pub columns: Vec<String>,
    /// The type OID of each column, in the order of `columns`.
    pub types: Vec<u32>,
    pub rows: Vec<Vec<Option<String>>>,
    /// The command tag (`SELECT 1`), when the statement completed.
    pub tag: Option<String>,
    /// The messages of the notices the server sent while the statement ran.
    pub notices: Vec<String>,
}

impl AdminRows {
    /// The value of `column` in the first row (`None`: no row, no such
    /// column, or NULL).
    pub fn first(&self, column: &str) -> Option<&str> {
        let index = self.columns.iter().position(|name| name == column)?;
        self.rows.first()?.get(index)?.as_deref()
    }
}

#[cfg(unix)]
pub use wire::AdminClient;

/// Non-Unix stub for [`AdminClient`] (Unix-domain admin sockets do not exist on Windows).
#[cfg(not(unix))]
pub struct AdminClient {
    _private: (),
}

#[cfg(not(unix))]
impl AdminClient {
    pub fn connect(_socket: &Path, _role: &str) -> Result<Self, AdminClientError> {
        let _ = (ADMIN_CLIENT_TIMEOUT, BOOTSTRAP_SUPERUSER);
        Err(AdminClientError::Io(
            "Unix admin sockets are not available on this platform".to_string(),
        ))
    }

    pub fn connect_with_timeout(_socket: &Path, _role: &str, _timeout: Duration) -> Result<Self, AdminClientError> {
        Err(AdminClientError::Io(
            "Unix admin sockets are not available on this platform".to_string(),
        ))
    }

    pub fn parameter(&self, _name: &str) -> Option<&str> {
        None
    }

    pub fn backend_key(&self) -> Option<(i32, i32)> {
        None
    }

    pub fn transaction_status(&self) -> u8 {
        b'I'
    }

    pub fn set_read_timeout(&self, _timeout: Option<Duration>) -> Result<(), AdminClientError> {
        Ok(())
    }

    pub fn simple_query(&mut self, _sql: &str) -> Result<AdminRows, AdminClientError> {
        Err(AdminClientError::Io(
            "Unix admin sockets are not available on this platform".to_string(),
        ))
    }
}

#[cfg(unix)]
mod wire {
    use super::{AdminClientError, AdminRows, ADMIN_CLIENT_TIMEOUT};
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;
    use std::path::Path;
    use std::time::Duration;

    /// Largest message body this client reads (a status answer is tiny).
    const MAX_MESSAGE: usize = 16 * 1024 * 1024;

    fn io(error: std::io::Error) -> AdminClientError {
        AdminClientError::Io(error.to_string())
    }

    fn malformed(what: &str) -> AdminClientError {
        AdminClientError::Protocol(format!("a malformed {what}"))
    }

    /// One NUL-terminated string from the front of `body`.
    fn take_cstring(body: &mut &[u8]) -> Option<String> {
        let all = *body;
        let end = all.iter().position(|byte| *byte == 0)?;
        let value = String::from_utf8_lossy(all.get(..end)?).into_owned();
        *body = all.get(end + 1..)?;
        Some(value)
    }

    fn take_bytes<'a>(body: &mut &'a [u8], count: usize) -> Option<&'a [u8]> {
        let all = *body;
        let head = all.get(..count)?;
        *body = all.get(count..)?;
        Some(head)
    }

    fn take_i16(body: &mut &[u8]) -> Option<i16> {
        take_bytes(body, 2)
            .and_then(|bytes| <[u8; 2]>::try_from(bytes).ok())
            .map(i16::from_be_bytes)
    }

    fn take_i32(body: &mut &[u8]) -> Option<i32> {
        take_bytes(body, 4)
            .and_then(|bytes| <[u8; 4]>::try_from(bytes).ok())
            .map(i32::from_be_bytes)
    }

    /// An ErrorResponse's fields as an error.
    fn server_error(mut body: &[u8]) -> AdminClientError {
        let (mut severity, mut sqlstate, mut message) = (String::new(), String::new(), String::new());
        while let Some((&field, rest)) = body.split_first() {
            if field == 0 {
                break;
            }
            body = rest;
            let Some(value) = take_cstring(&mut body) else {
                break;
            };
            match field {
                b'S' => severity = value,
                b'C' => sqlstate = value,
                b'M' => message = value,
                _ => {}
            }
        }
        AdminClientError::Server {
            severity,
            sqlstate,
            message,
        }
    }

    /// The message of a NoticeResponse (its `M` field).
    fn notice_message(mut body: &[u8]) -> Option<String> {
        while let Some((&field, rest)) = body.split_first() {
            if field == 0 {
                break;
            }
            body = rest;
            let value = take_cstring(&mut body)?;
            if field == b'M' {
                return Some(value);
            }
        }
        None
    }

    /// A blocking session on a server's admin socket.
    pub struct AdminClient {
        stream: UnixStream,
        parameters: HashMap<String, String>,
        /// BackendKeyData: the process id and secret a CancelRequest names.
        backend_key: Option<(i32, i32)>,
        /// The transaction status of the last ReadyForQuery (`I`, `T`, `E`).
        transaction_status: u8,
    }

    impl AdminClient {
        /// Connect to the admin socket at `socket` and log in as `role`.
        pub fn connect(socket: &Path, role: &str) -> Result<Self, AdminClientError> {
            Self::connect_with_timeout(socket, role, ADMIN_CLIENT_TIMEOUT)
        }

        /// [`Self::connect`] with another bound on every read and write.
        pub fn connect_with_timeout(socket: &Path, role: &str, timeout: Duration) -> Result<Self, AdminClientError> {
            let stream = UnixStream::connect(socket).map_err(io)?;
            stream.set_read_timeout(Some(timeout)).map_err(io)?;
            stream.set_write_timeout(Some(timeout)).map_err(io)?;
            let mut client = Self {
                stream,
                parameters: HashMap::new(),
                backend_key: None,
                transaction_status: b'I',
            };
            let mut body = Vec::new();
            body.extend_from_slice(&196_608_i32.to_be_bytes()); // protocol 3.0
            for (name, value) in [
                ("user", role),
                ("database", "postgres"),
                ("application_name", "heliosdb-nano"),
            ] {
                body.extend_from_slice(name.as_bytes());
                body.push(0);
                body.extend_from_slice(value.as_bytes());
                body.push(0);
            }
            body.push(0);
            let length = i32::try_from(body.len() + 4).map_err(|_| malformed("startup message"))?;
            let mut message = length.to_be_bytes().to_vec();
            message.extend_from_slice(&body);
            client.stream.write_all(&message).map_err(io)?;
            loop {
                let (kind, body) = client.read_message()?;
                let mut body = body.as_slice();
                match kind {
                    b'R' => match take_i32(&mut body) {
                        Some(0) => {}
                        Some(_) => return Err(AdminClientError::PasswordRequired { role: role.to_string() }),
                        None => return Err(malformed("authentication request")),
                    },
                    b'S' => {
                        if let (Some(name), Some(value)) = (take_cstring(&mut body), take_cstring(&mut body)) {
                            client.parameters.insert(name, value);
                        }
                    }
                    b'K' => {
                        if let (Some(pid), Some(secret)) = (take_i32(&mut body), take_i32(&mut body)) {
                            client.backend_key = Some((pid, secret));
                        }
                    }
                    b'E' => return Err(server_error(body)),
                    b'Z' => {
                        client.transaction_status = body.first().copied().unwrap_or(b'I');
                        return Ok(client);
                    }
                    // NoticeResponse, anything informational.
                    _ => {}
                }
            }
        }

        /// A parameter the server reported at startup (`server_version`,
        /// `in_hot_standby`, …).
        pub fn parameter(&self, name: &str) -> Option<&str> {
            self.parameters.get(name).map(String::as_str)
        }

        /// The process id and secret key the server sent at startup, which a
        /// CancelRequest for this session names ([`super::cancel_request`]).
        pub fn backend_key(&self) -> Option<(i32, i32)> {
            self.backend_key
        }

        /// The transaction status of the last ReadyForQuery: `I` idle, `T` in
        /// a transaction block, `E` in a failed one.
        pub fn transaction_status(&self) -> u8 {
            self.transaction_status
        }

        /// Bound every later read by `timeout` (`None`: wait as long as the
        /// statement runs, what an interactive shell wants).
        pub fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<(), AdminClientError> {
            self.stream.set_read_timeout(timeout).map_err(io)
        }

        /// Run one statement (the simple query protocol) and collect its rows.
        pub fn simple_query(&mut self, sql: &str) -> Result<AdminRows, AdminClientError> {
            let length = i32::try_from(sql.len() + 5).map_err(|_| malformed("query (too long)"))?;
            let mut message = vec![b'Q'];
            message.extend_from_slice(&length.to_be_bytes());
            message.extend_from_slice(sql.as_bytes());
            message.push(0);
            self.stream.write_all(&message).map_err(io)?;
            let mut rows = AdminRows::default();
            let mut failure = None;
            loop {
                let (kind, body) = self.read_message()?;
                let mut body = body.as_slice();
                match kind {
                    b'T' => {
                        let count = take_i16(&mut body).ok_or_else(|| malformed("row description"))?;
                        for _ in 0..count {
                            let name = take_cstring(&mut body).ok_or_else(|| malformed("row description"))?;
                            // table oid, column number, then the type oid; then
                            // type size, type modifier, format code.
                            take_bytes(&mut body, 6).ok_or_else(|| malformed("row description"))?;
                            let type_oid = take_i32(&mut body).ok_or_else(|| malformed("row description"))?;
                            take_bytes(&mut body, 8).ok_or_else(|| malformed("row description"))?;
                            rows.columns.push(name);
                            rows.types.push(u32::from_ne_bytes(type_oid.to_ne_bytes()));
                        }
                    }
                    b'D' => {
                        let count = take_i16(&mut body).ok_or_else(|| malformed("data row"))?;
                        let mut row = Vec::new();
                        for _ in 0..count {
                            let length = take_i32(&mut body).ok_or_else(|| malformed("data row"))?;
                            row.push(match usize::try_from(length) {
                                Err(_) => None,
                                Ok(length) => Some(
                                    String::from_utf8_lossy(
                                        take_bytes(&mut body, length).ok_or_else(|| malformed("data row"))?,
                                    )
                                    .into_owned(),
                                ),
                            });
                        }
                        rows.rows.push(row);
                    }
                    b'C' => rows.tag = take_cstring(&mut body),
                    b'E' => failure = Some(server_error(body)),
                    b'N' => rows.notices.extend(notice_message(body)),
                    b'Z' => {
                        self.transaction_status = body.first().copied().unwrap_or(b'I');
                        return failure.map_or(Ok(rows), Err);
                    }
                    _ => {}
                }
            }
        }

        /// One backend message: its type and its body.
        fn read_message(&mut self) -> Result<(u8, Vec<u8>), AdminClientError> {
            let mut header = [0_u8; 5];
            self.stream.read_exact(&mut header).map_err(io)?;
            let [kind, a, b, c, d] = header;
            let length = usize::try_from(i32::from_be_bytes([a, b, c, d]))
                .ok()
                .and_then(|length| length.checked_sub(4))
                .filter(|length| *length <= MAX_MESSAGE)
                .ok_or_else(|| malformed("message length"))?;
            let mut body = vec![0_u8; length];
            self.stream.read_exact(&mut body).map_err(io)?;
            Ok((kind, body))
        }
    }

    impl Drop for AdminClient {
        fn drop(&mut self) {
            // Terminate: the server ends the session without an error.
            let _ = self.stream.write_all(&[b'X', 0, 0, 0, 4]);
        }
    }
}

/// Ask the server listening on `socket` to cancel the statement the session
/// with BackendKeyData `(pid, secret)` is running (a CancelRequest on a new
/// connection; the server answers nothing and closes it).
#[cfg(unix)]
pub fn cancel_request(socket: &Path, pid: i32, secret: i32) -> Result<(), AdminClientError> {
    use std::io::Write;
    let mut stream =
        std::os::unix::net::UnixStream::connect(socket).map_err(|error| AdminClientError::Io(error.to_string()))?;
    let mut message = Vec::with_capacity(16);
    message.extend_from_slice(&16_i32.to_be_bytes());
    message.extend_from_slice(&80_877_102_i32.to_be_bytes()); // the CancelRequest code
    message.extend_from_slice(&pid.to_be_bytes());
    message.extend_from_slice(&secret.to_be_bytes());
    stream
        .write_all(&message)
        .map_err(|error| AdminClientError::Io(error.to_string()))
}

/// What a running server says about itself.
#[derive(Clone, Debug, PartialEq)]
pub struct ServerStatus {
    /// The server's version (`5.0.0`).
    pub version: String,
    /// `standalone`, `primary` or `standby`.
    pub role: String,
    /// Its replication state (`streaming`, `fenced`, …).
    pub state: String,
    /// It serves what its role serves.
    pub ready: bool,
    /// The replication epoch its store holds.
    pub epoch: Option<u64>,
    /// A standby's lag behind its primary, when it knows it.
    pub lag_bytes: Option<u64>,
    pub lag_secs: Option<f64>,
    /// Sessions connected now (this one included).
    pub connections: Option<u64>,
}

/// The version inside a `server_version` such as `18.0 (PG Wire Protocol v3.0; HeliosDB Nano 5.5.1)`.
pub fn product_version(server_version: &str) -> String {
    server_version
        .rsplit_once("Nano ")
        .map(|(_, rest)| rest.trim_end_matches(')').trim().to_string())
        .filter(|version| !version.is_empty())
        .unwrap_or_else(|| server_version.to_string())
}

/// Ask the server listening on the admin socket at `socket` for its status.
#[cfg(unix)]
pub fn server_status(socket: &Path) -> Result<ServerStatus, AdminClientError> {
    let mut client = AdminClient::connect(socket, BOOTSTRAP_SUPERUSER)?;
    let version = product_version(client.parameter("server_version").unwrap_or_default());
    // Answered in every posture, a standby that is not ready included.
    let node = client.simple_query("SELECT * FROM heliosdb_standby_status")?;
    let role = node.first("role").unwrap_or("unknown").to_string();
    let standby = role == "standby";
    let number = |column: &str| node.first(column).and_then(|text| text.parse::<u64>().ok());
    // A standby that is not ready refuses ordinary reads: the count is then
    // not known, which is not a failure of the status.
    let connections = client
        .simple_query("SELECT count(*) AS connections FROM pg_stat_activity")
        .ok()
        .and_then(|rows| rows.first("connections").and_then(|text| text.parse::<u64>().ok()));
    Ok(ServerStatus {
        version,
        state: node.first("state").unwrap_or("unknown").to_string(),
        ready: matches!(node.first("ready"), Some("t" | "true")),
        epoch: number("epoch"),
        lag_bytes: number("lag_bytes").filter(|_| standby),
        lag_secs: node
            .first("lag_secs")
            .and_then(|text| text.parse::<f64>().ok())
            .filter(|_| standby),
        connections,
        role,
    })
}

/// Where `heliosdb-nano status` got its answer.
#[derive(Clone, Debug, PartialEq)]
pub enum LiveStatus {
    /// From the running server, through the admin socket at this path.
    Server(ServerStatus, PathBuf),
    /// The server was not asked (the reason): the answer is the files'.
    Files(String),
}

/// The status of the running server that owns `data_dir` (or is process
/// `pid`), asked through its admin socket; [`LiveStatus::Files`] with the
/// reason when it cannot be asked.
pub fn live_status(data_dir: Option<&Path>, pid: Option<i32>) -> LiveStatus {
    let located = match (data_dir, pid) {
        (Some(data_dir), _) => locate(AdminLocator::DataDir(data_dir)),
        (None, Some(pid)) => locate(AdminLocator::Pid(pid)),
        (None, None) => return LiveStatus::Files("no data directory and no process to ask".to_string()),
    };
    // Nothing answers inside the data directory: the server may have been
    // started with another `--admin-socket`, which its command line names.
    let located = match (located, data_dir, pid) {
        (Ok(endpoint), Some(_), Some(pid)) if !endpoint.listening => match locate(AdminLocator::Pid(pid)) {
            Ok(moved) if moved.listening => Ok(moved),
            _ => Ok(endpoint),
        },
        (located, _, _) => located,
    };
    let endpoint = match located {
        Ok(endpoint) => endpoint,
        Err(NotLocated(why)) => return LiveStatus::Files(why),
    };
    if !endpoint.listening {
        return LiveStatus::Files(format!(
            "no server answers on the admin socket {}",
            endpoint.socket.display()
        ));
    }
    #[cfg(unix)]
    {
        match server_status(&endpoint.socket) {
            Ok(status) => LiveStatus::Server(status, endpoint.socket),
            Err(error) => LiveStatus::Files(error.to_string()),
        }
    }
    #[cfg(not(unix))]
    {
        LiveStatus::Files("this platform has no admin socket".to_string())
    }
}

impl LiveStatus {
    /// `server` or `files`.
    pub fn source(&self) -> &'static str {
        match self {
            Self::Server(..) => "server",
            Self::Files(_) => "files",
        }
    }

    /// The lines `status` prints under its process report.
    pub fn lines(&self) -> Vec<String> {
        match self {
            Self::Files(why) => vec![format!(
                "  Source: the PID file and the data directory (the running server was not asked: {why})"
            )],
            Self::Server(status, socket) => {
                let mut lines = vec![
                    format!("  Source: the running server (admin socket {})", socket.display()),
                    format!("  Version: {}", status.version),
                    format!("  Role: {}", status.role),
                    format!("  State: {}", status.state),
                    format!("  Ready: {}", if status.ready { "yes" } else { "no" }),
                ];
                if let Some(epoch) = status.epoch {
                    lines.push(format!("  Epoch: {epoch}"));
                }
                match (status.lag_bytes, status.lag_secs) {
                    (Some(bytes), Some(secs)) => lines.push(format!("  Replication lag: {bytes} bytes, {secs:.1} s")),
                    (Some(bytes), None) => lines.push(format!("  Replication lag: {bytes} bytes")),
                    _ => {}
                }
                if let Some(connections) = status.connections {
                    lines.push(format!("  Connections: {connections}"));
                }
                lines
            }
        }
    }

    /// The `server` object of `status --json` (`null` when the server was
    /// not asked) and, beside it, why not.
    pub fn json(&self) -> (serde_json::Value, serde_json::Value) {
        match self {
            Self::Files(why) => (serde_json::Value::Null, serde_json::json!(why)),
            Self::Server(status, socket) => (
                serde_json::json!({
                    "admin_socket": socket,
                    "version": status.version,
                    "role": status.role,
                    "state": status.state,
                    "ready": status.ready,
                    "epoch": status.epoch,
                    "lag_bytes": status.lag_bytes,
                    "lag_secs": status.lag_secs,
                    "connections": status.connections,
                }),
                serde_json::Value::Null,
            ),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn arguments(text: &str) -> Vec<String> {
        text.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn the_socket_is_inside_the_data_directory_of_the_command_line() {
        let cwd = Path::new("/srv/hdb");
        for (line, want) in [
            (
                "heliosdb-nano start --data-dir /var/lib/hdb --port 5432",
                "/var/lib/hdb/.s.hdb.admin",
            ),
            ("heliosdb-nano start -d /var/lib/hdb", "/var/lib/hdb/.s.hdb.admin"),
            (
                "heliosdb-nano start --data-dir=/var/lib/hdb",
                "/var/lib/hdb/.s.hdb.admin",
            ),
            ("heliosdb-nano start --data-dir data", "/srv/hdb/data/.s.hdb.admin"),
            (
                "heliosdb-nano start -d data --admin-socket /run/hdb/a.sock",
                "/run/hdb/a.sock",
            ),
            (
                "heliosdb-nano start --memory --admin-socket=run/a.sock",
                "/srv/hdb/run/a.sock",
            ),
        ] {
            assert_eq!(
                socket_from_arguments(&arguments(line), Some(cwd)),
                Ok(PathBuf::from(want)),
                "{line}"
            );
        }
    }

    #[test]
    fn a_server_without_an_admin_socket_says_why() {
        let off = socket_from_arguments(&arguments("heliosdb-nano start -d data --admin-socket off"), None);
        assert!(off.unwrap_err().contains("--admin-socket off"));
        let memory = socket_from_arguments(&arguments("heliosdb-nano start --memory"), None);
        assert!(memory.unwrap_err().contains("--data-dir"));
    }

    #[test]
    fn a_data_directory_locates_its_socket_and_nothing_listens_on_a_missing_one() {
        let dir = tempfile::tempdir().unwrap();
        let endpoint = locate(AdminLocator::DataDir(dir.path())).unwrap();
        assert_eq!(endpoint.socket, default_socket_path(dir.path()));
        assert!(!endpoint.listening);
        let status = live_status(Some(dir.path()), None);
        assert_eq!(status.source(), "files");
        assert!(
            status.lines()[0].contains("no server answers on the admin socket"),
            "{status:?}"
        );
        assert_eq!(status.json().0, serde_json::Value::Null);
    }

    #[test]
    fn a_pid_file_that_names_no_process_is_not_located() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("server.pid");
        assert!(locate(AdminLocator::PidFile(&pid_file)).is_err());
        std::fs::write(&pid_file, "not a pid\n").unwrap();
        let refused = locate(AdminLocator::PidFile(&pid_file)).unwrap_err();
        assert!(refused.to_string().contains("holds no process id"), "{refused}");
    }

    #[test]
    fn the_product_version_is_read_out_of_the_server_version() {
        assert_eq!(product_version("16.0 (HeliosDB Nano 5.0.0)"), "5.0.0");
        assert_eq!(
            product_version("18.0 (PG Wire Protocol v3.0; HeliosDB Nano 5.5.1)"),
            "5.5.1"
        );
        assert_eq!(product_version("16.0"), "16.0");
    }

    #[test]
    fn the_status_lines_say_where_the_answer_came_from() {
        let status = LiveStatus::Server(
            ServerStatus {
                version: "5.0.0".to_string(),
                role: "standby".to_string(),
                state: "streaming".to_string(),
                ready: true,
                epoch: Some(3),
                lag_bytes: Some(128),
                lag_secs: Some(0.5),
                connections: Some(4),
            },
            PathBuf::from("/data/.s.hdb.admin"),
        );
        let lines = status.lines().join("\n");
        for want in [
            "Source: the running server (admin socket /data/.s.hdb.admin)",
            "Version: 5.0.0",
            "Role: standby",
            "State: streaming",
            "Ready: yes",
            "Epoch: 3",
            "Replication lag: 128 bytes, 0.5 s",
            "Connections: 4",
        ] {
            assert!(lines.contains(want), "{want}: {lines}");
        }
        assert_eq!(status.json().0["role"], "standby");
        assert_eq!(status.source(), "server");
    }
}
