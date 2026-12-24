//! The admin socket: a Unix socket through which the server's own
//! operating-system user administers the running server.
//!
//! It speaks the PostgreSQL wire protocol through the ordinary connection
//! handler, so every statement works on it. What makes it the admin path:
//!
//! * the file is created with mode 0600 and belongs to the server's user,
//!   and its directory must not be writable by others (otherwise anyone
//!   could put another socket in its place) — a socket whose directory is
//!   refused is not started;
//! * every accepted connection has its peer's uid read from the kernel
//!   ([`super::peer`]); a peer that is neither the server's user nor root is
//!   disconnected before a protocol byte is answered;
//! * a login on it is never trust ([`super::login`]).
//!
//! By default the socket is [`ADMIN_SOCKET_FILE`] inside the data directory.
//! It is bound only once that directory holds the store (a standby that is
//! still copying its data has no directory to put it in), a file left by a
//! crashed server is replaced only after checking that nothing listens on
//! it, the server binds it again if its file is removed under it (a data
//! directory that was swapped for a new copy), and a clean shutdown removes
//! it.
//!
//! A platform without Unix sockets and peer credentials has no admin socket:
//! asking for one there is refused at start.

use std::path::{Path, PathBuf};

/// The admin socket's file name inside a data directory.
pub const ADMIN_SOCKET_FILE: &str = ".s.hdb.admin";

/// The value of `--admin-socket` / `[server] admin_socket` that disables it.
pub const ADMIN_SOCKET_OFF: &str = "off";

/// Connections the admin socket serves at once. Its own limit, apart from
/// `max_connections`: an administrator gets in when the ordinary listeners
/// are full.
pub const ADMIN_MAX_CONNECTIONS: usize = 16;

/// The default permissions of the ordinary PostgreSQL and MySQL sockets:
/// the server's user and group.
pub const DEFAULT_SOCKET_MODE: u32 = 0o770;

/// Where the admin socket is, as configured.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminSocketSetting {
    /// Inside the data directory, when there is one.
    Default,
    /// No admin socket.
    Off,
    /// This path.
    Path(PathBuf),
}

impl AdminSocketSetting {
    /// The setting `value` (`--admin-socket`, `[server] admin_socket`) asks
    /// for: absent or empty is the default, `off` disables it.
    pub fn parse(value: Option<&str>) -> Self {
        match value.map(str::trim) {
            None | Some("") => Self::Default,
            Some(value) if value.eq_ignore_ascii_case(ADMIN_SOCKET_OFF) => Self::Off,
            Some(value) => Self::Path(PathBuf::from(value)),
        }
    }

    /// The path the server listens on, for a server with `data_dir` (`None`:
    /// in memory); `None` when it has no admin socket.
    pub fn resolve(&self, data_dir: Option<&Path>) -> Option<PathBuf> {
        match self {
            Self::Off => None,
            Self::Path(path) => Some(absolute(path)),
            Self::Default => data_dir.map(default_socket_path),
        }
    }

    /// Whether the path was asked for by name (a failure to start it then
    /// refuses the server's start; the default one is only reported).
    pub fn is_explicit(&self) -> bool {
        matches!(self, Self::Path(_))
    }
}

/// The admin socket of the server that owns `data_dir`, unless it was moved.
pub fn default_socket_path(data_dir: &Path) -> PathBuf {
    absolute(data_dir).join(ADMIN_SOCKET_FILE)
}

fn absolute(path: &Path) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

/// A socket mode as written in a flag or a config file: octal digits
/// (`770`, `0770`, `0o770`), permission bits only.
pub fn parse_socket_mode(text: &str) -> std::result::Result<u32, String> {
    let digits = text.trim();
    let digits = digits
        .strip_prefix("0o")
        .or_else(|| digits.strip_prefix("0O"))
        .unwrap_or(digits);
    match u32::from_str_radix(digits, 8) {
        Ok(mode) if mode <= 0o777 && !digits.is_empty() => Ok(mode),
        _ => Err(format!(
            "invalid socket mode '{text}': expected octal permission bits such as 0770 or 0660"
        )),
    }
}

/// What the admin socket serves its sessions with: the same database,
/// credentials and connection policy as the PostgreSQL listener.
#[derive(Clone)]
pub struct AdminServing {
    /// The database a new connection is served by (it changes on a
    /// standby that is promoted).
    pub database: tokio::sync::watch::Receiver<std::sync::Arc<crate::EmbeddedDatabase>>,
    pub auth: std::sync::Arc<crate::protocol::postgres::auth::AuthManager>,
    pub timeouts: crate::protocol::postgres::timeouts::ConnectionTimeouts,
}

/// Start the admin socket `setting` asks for, for a server whose data
/// directory is `data_dir` (`None`: an in-memory server, which has no
/// default socket). Inside a tokio runtime.
///
/// The default socket lives in the data directory and is bound once the
/// store is there (a standby may still be copying it). A refusal of the
/// default one is reported and the server goes on without it (`Ok(None)`);
/// a refusal of a socket asked for by path is this call's error and refuses
/// the server's start, as does asking for one on a platform that has none.
pub fn start_configured(
    setting: &AdminSocketSetting,
    data_dir: Option<&Path>,
    serving: AdminServing,
) -> crate::Result<Option<AdminSocket>> {
    let Some(path) = setting.resolve(data_dir) else {
        return Ok(None);
    };
    #[cfg(unix)]
    {
        let store_dir = data_dir
            .filter(|dir| path.parent() == std::path::absolute(dir).ok().as_deref())
            .map(Path::to_path_buf);
        match start(path, store_dir, serving) {
            Ok(socket) => {
                tracing::info!("Admin socket at {}", socket.path().display());
                Ok(Some(socket))
            }
            Err(error) if setting.is_explicit() => Err(error),
            Err(error) => {
                tracing::error!("{error}");
                eprintln!("    admin socket: {error}");
                Ok(None)
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = serving;
        if setting.is_explicit() {
            return Err(unsupported(&path));
        }
        Ok(None)
    }
}

/// A started admin socket (never constructed on a platform without them).
#[cfg(not(unix))]
pub struct AdminSocket(());

#[cfg(not(unix))]
impl AdminSocket {
    /// Where it listens.
    pub fn path(&self) -> &Path {
        Path::new("")
    }

    /// Nothing to stop.
    pub async fn shutdown(self) {}
}

#[cfg(unix)]
pub use unix::*;

/// No Unix sockets or peer credentials on this platform: an admin socket
/// that was asked for is refused.
#[cfg(not(unix))]
pub fn unsupported(path: &Path) -> crate::Error {
    crate::Error::config(format!(
        "the admin socket ({}) needs Unix sockets and peer credentials, which this platform does not have; \
         start with --admin-socket off",
        path.display()
    ))
}

#[cfg(unix)]
mod unix {
    use super::super::peer::{peer_uid, peer_verdict, server_uid};
    use super::AdminServing;
    use crate::{Error, Result};
    use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;

    /// How often a listening server checks that its socket file is still its
    /// own, and how often one that could not bind yet tries again.
    const REBIND_CHECK: Duration = Duration::from_secs(2);

    /// Longest socket path the kernel takes (`sun_path`, less its NUL).
    const MAX_SOCKET_PATH: usize = 107;

    /// The directory an admin socket at `path` lives in must exist, belong
    /// to the server's user (or root) and not be writable by others.
    pub fn check_socket_directory(path: &Path) -> Result<()> {
        let directory = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .ok_or_else(|| Error::config(format!("the admin socket path {} names no directory", path.display())))?;
        let metadata = std::fs::metadata(directory).map_err(|error| {
            Error::config(format!(
                "the admin socket's directory {} cannot be inspected: {error}",
                directory.display()
            ))
        })?;
        if !metadata.is_dir() {
            return Err(Error::config(format!(
                "the admin socket's directory {} is not a directory",
                directory.display()
            )));
        }
        let mode = metadata.mode() & 0o7777;
        if mode & 0o002 != 0 {
            return Err(Error::config(format!(
                "the admin socket is not started: its directory {} is writable by others (mode {mode:04o}), so \
                 anyone could put another socket in its place. Remove that permission (chmod o-w {}) or name a \
                 socket in a private directory with --admin-socket <path>",
                directory.display(),
                directory.display()
            )));
        }
        let owner = metadata.uid();
        if owner != server_uid() && owner != 0 {
            return Err(Error::config(format!(
                "the admin socket is not started: its directory {} belongs to uid {owner}, not to the server's user \
                 (uid {}), who could not keep others from replacing the socket. Name a socket in a directory of the \
                 server's user with --admin-socket <path>",
                directory.display(),
                server_uid()
            )));
        }
        Ok(())
    }

    /// Make room for a socket at `path`: nothing there is fine; a socket
    /// nobody listens on (a crashed server's) is removed; a socket a server
    /// answers on, or anything that is not a socket, is left alone and
    /// refused.
    pub fn clear_stale_socket(path: &Path) -> Result<()> {
        let metadata = match std::fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => {
                return Err(Error::config(format!(
                    "the admin socket path {} cannot be inspected: {error}",
                    path.display()
                )))
            }
        };
        if !metadata.file_type().is_socket() {
            return Err(Error::config(format!(
                "the admin socket is not started: {} exists and is not a socket; it is left as it is",
                path.display()
            )));
        }
        match std::os::unix::net::UnixStream::connect(path) {
            Ok(_listening) => Err(Error::config(format!(
                "the admin socket is not started: a server is listening on {} already",
                path.display()
            ))),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
                ) =>
            {
                match std::fs::remove_file(path) {
                    Ok(()) => {
                        tracing::info!(
                            "removed the stale admin socket {} (nothing listened on it)",
                            path.display()
                        );
                        Ok(())
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Err(error) => Err(Error::config(format!(
                        "the stale admin socket {} cannot be removed: {error}",
                        path.display()
                    ))),
                }
            }
            Err(error) => Err(Error::config(format!(
                "the admin socket is not started: whether a server listens on {} cannot be told ({error}); it is \
                 left as it is",
                path.display()
            ))),
        }
    }

    /// A bound admin socket and the identity of its file.
    pub struct BoundSocket {
        listener: tokio::net::UnixListener,
        /// `(device, inode)` of the socket file this listener created.
        identity: (u64, u64),
    }

    /// Bind the admin socket at `path` (inside a tokio runtime): its
    /// directory checked, a stale file replaced, the file's mode 0600 and
    /// its owner the server's user.
    pub fn bind_admin_socket(path: &Path) -> Result<BoundSocket> {
        if path.as_os_str().len() > MAX_SOCKET_PATH {
            return Err(Error::config(format!(
                "the admin socket is not started: its path {} is longer than a Unix socket's may be \
                 ({MAX_SOCKET_PATH} bytes); name a shorter one with --admin-socket <path>",
                path.display()
            )));
        }
        check_socket_directory(path)?;
        clear_stale_socket(path)?;
        let listener = tokio::net::UnixListener::bind(path)
            .map_err(|error| Error::config(format!("the admin socket {} cannot be bound: {error}", path.display())))?;
        let secured = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .and_then(|()| std::fs::symlink_metadata(path))
            .map_err(|error| format!("its permissions cannot be set: {error}"))
            .and_then(|metadata| {
                if metadata.uid() == server_uid() {
                    Ok((metadata.dev(), metadata.ino()))
                } else {
                    Err(format!(
                        "its file belongs to uid {}, not to the server's user (uid {})",
                        metadata.uid(),
                        server_uid()
                    ))
                }
            });
        match secured {
            Ok(identity) => Ok(BoundSocket { listener, identity }),
            Err(why) => {
                drop(listener);
                let _ = std::fs::remove_file(path);
                Err(Error::config(format!(
                    "the admin socket {} is not started: {why}",
                    path.display()
                )))
            }
        }
    }

    /// Whether the file at `path` is still the socket `identity` names.
    fn still_ours(path: &Path, identity: (u64, u64)) -> bool {
        std::fs::symlink_metadata(path)
            .is_ok_and(|metadata| metadata.file_type().is_socket() && (metadata.dev(), metadata.ino()) == identity)
    }

    /// Whether the store the socket waits for is there: `store_dir` holds a
    /// database (its `CURRENT`), or nothing is waited for.
    fn store_ready(store_dir: Option<&Path>) -> bool {
        store_dir.is_none_or(|dir| std::fs::symlink_metadata(dir.join("CURRENT")).is_ok_and(|m| m.is_file()))
    }

    /// A started admin socket running on its own dedicated single-worker
    /// Tokio runtime so PGWire saturation cannot starve `.s.hdb.admin`.
    pub struct AdminSocket {
        path: PathBuf,
        identity: Arc<parking_lot::Mutex<Option<(u64, u64)>>>,
        runtime: Option<tokio::runtime::Runtime>,
        task: Option<tokio::task::JoinHandle<()>>,
    }

    impl AdminSocket {
        /// Where it listens.
        pub fn path(&self) -> &Path {
            &self.path
        }

        /// Whether it is bound now (`false`: still waiting for the store).
        pub fn is_bound(&self) -> bool {
            self.identity.lock().is_some()
        }

        /// Stop accepting, remove the socket file — only the one this
        /// server created — and shut down the dedicated `"helio-admin"`
        /// runtime safely off any async worker thread.
        pub async fn shutdown(mut self) {
            if let Some(task) = self.task.take() {
                task.abort();
                let _ = task.await;
            }
            let identity = self.identity.lock().take();
            if identity.is_some_and(|identity| still_ours(&self.path, identity)) {
                let _ = std::fs::remove_file(&self.path);
            }
            if let Some(rt) = self.runtime.take() {
                let (done_tx, done_rx) = tokio::sync::oneshot::channel();
                match std::thread::Builder::new()
                    .name("helio-admin-stop".into())
                    .spawn(move || {
                        rt.shutdown_timeout(Duration::from_secs(2));
                        let _ = done_tx.send(());
                    }) {
                    Ok(_) => {
                        let _ = done_rx.await;
                    }
                    Err(_) => {
                        // Never drop `Runtime` directly inside an async task.
                    }
                }
            }
        }
    }

    impl Drop for AdminSocket {
        fn drop(&mut self) {
            if let Some(task) = self.task.take() {
                task.abort();
            }
            if let Some(rt) = self.runtime.take() {
                rt.shutdown_background();
            }
        }
    }

    /// Start the admin socket at `path` on its own dedicated `"helio-admin"`
    /// runtime.
    ///
    /// `store_dir`: the data directory the socket lives in, when it does —
    /// the socket is bound only once that directory holds the store, now or
    /// later. With the store there (or no `store_dir`) it is bound before
    /// this returns, and a refusal is this call's error.
    pub fn start(path: PathBuf, store_dir: Option<PathBuf>, serving: AdminServing) -> Result<AdminSocket> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(4)
            .thread_stack_size(crate::stack_guard::STATEMENT_THREAD_STACK)
            .thread_name("helio-admin")
            .enable_all()
            .build()
            .map_err(|e| Error::internal(format!("failed to start admin runtime: {e}")))?;
        let rt_handle = runtime.handle().clone();
        // Bind inside `runtime.enter()` so the listener fd registers on
        // `"helio-admin"`'s reactor rather than the main PGWire worker pool.
        // Call `shutdown_background()` on error so `Runtime::drop` never runs
        // on an async worker if `bind_admin_socket` refuses the path.
        let bound_res = {
            let _guard = runtime.enter();
            if store_ready(store_dir.as_deref()) {
                bind_admin_socket(&path).map(Some)
            } else {
                Ok(None)
            }
        };
        let bound = match bound_res {
            Ok(b) => b,
            Err(e) => {
                runtime.shutdown_background();
                return Err(e);
            }
        };
        let identity = Arc::new(parking_lot::Mutex::new(bound.as_ref().map(|socket| socket.identity)));
        let task = rt_handle.spawn(run(
            path.clone(),
            store_dir,
            bound,
            Arc::clone(&identity),
            serving,
            rt_handle.clone(),
        ));
        Ok(AdminSocket {
            path,
            identity,
            runtime: Some(runtime),
            task: Some(task),
        })
    }

    enum Step {
        Accepted(tokio::net::UnixStream),
        AcceptFailed(std::io::Error),
        Check,
    }

    async fn run(
        path: PathBuf,
        store_dir: Option<PathBuf>,
        mut bound: Option<BoundSocket>,
        identity: Arc<parking_lot::Mutex<Option<(u64, u64)>>>,
        serving: AdminServing,
        rt_handle: tokio::runtime::Handle,
    ) {
        let limiter = Arc::new(tokio::sync::Semaphore::new(super::ADMIN_MAX_CONNECTIONS));
        let mut last_refusal: Option<String> = None;
        let mut check = tokio::time::interval(REBIND_CHECK);
        check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let Some(socket) = bound.as_ref() else {
                if store_ready(store_dir.as_deref()) {
                    match bind_admin_socket(&path) {
                        Ok(socket) => {
                            *identity.lock() = Some(socket.identity);
                            tracing::info!("admin socket listening on {}", path.display());
                            bound = Some(socket);
                            last_refusal = None;
                            continue;
                        }
                        Err(error) => {
                            // Said once per reason, not every two seconds.
                            let reason = error.to_string();
                            if last_refusal.as_deref() != Some(reason.as_str()) {
                                tracing::error!("{reason}");
                                last_refusal = Some(reason);
                            }
                        }
                    }
                }
                tokio::time::sleep(REBIND_CHECK).await;
                continue;
            };
            let step = tokio::select! {
                accepted = socket.listener.accept() => match accepted {
                    Ok((stream, _)) => Step::Accepted(stream),
                    Err(error) => Step::AcceptFailed(error),
                },
                _ = check.tick() => Step::Check,
            };
            match step {
                Step::Accepted(stream) => accept(stream, &limiter, &serving, &rt_handle),
                Step::AcceptFailed(error) => {
                    tracing::error!("admin socket accept error: {error}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Step::Check => {
                    if !still_ours(&path, socket.identity) {
                        tracing::warn!(
                            "the admin socket file {} is gone or is no longer this server's; binding it again",
                            path.display()
                        );
                        *identity.lock() = None;
                        bound = None;
                    }
                }
            }
        }
    }

    /// One accepted connection: the peer check, then the session.
    fn accept(
        stream: tokio::net::UnixStream,
        limiter: &Arc<tokio::sync::Semaphore>,
        serving: &AdminServing,
        rt_handle: &tokio::runtime::Handle,
    ) {
        let uid = match peer_uid(&stream) {
            Ok(uid) => uid,
            Err(error) => {
                tracing::warn!("admin socket: a peer's credentials cannot be read ({error}); disconnected");
                return;
            }
        };
        let verdict = peer_verdict(uid, server_uid());
        if !verdict.accepted() {
            // Dropped here: nothing was read from it and nothing is answered.
            tracing::warn!(
                "admin socket: a connection from uid {uid} was disconnected (only uid {} and root may connect)",
                server_uid()
            );
            return;
        }
        let Ok(permit) = Arc::clone(limiter).try_acquire_owned() else {
            tracing::warn!(
                "admin socket connection limit reached ({}), rejecting",
                super::ADMIN_MAX_CONNECTIONS
            );
            return;
        };
        let registry = crate::protocol::postgres::sessions::registry();
        let ticket = registry.admit(Some(format!("admin socket, uid {uid}")));
        let ticket_id = ticket.id();
        let database = Arc::clone(&serving.database.borrow());
        ticket.serve(database.storage.instance_id());
        let auth = Arc::clone(&serving.auth);
        let timeouts = serving.timeouts.clone();
        let owner = verdict.is_owner();
        let task = rt_handle.spawn(async move {
            let _permit = permit;
            if let Err(error) = crate::protocol::postgres::handler::handle_connection_admin(
                database, stream, auth, timeouts, ticket, owner,
            )
            .await
            {
                tracing::debug!("admin socket connection error: {error}");
            }
        });
        registry.attach_abort(ticket_id, task.abort_handle());
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn the_setting_is_the_default_off_or_a_path() {
        assert_eq!(AdminSocketSetting::parse(None), AdminSocketSetting::Default);
        assert_eq!(AdminSocketSetting::parse(Some("")), AdminSocketSetting::Default);
        assert_eq!(AdminSocketSetting::parse(Some("off")), AdminSocketSetting::Off);
        assert_eq!(AdminSocketSetting::parse(Some("OFF")), AdminSocketSetting::Off);
        assert_eq!(
            AdminSocketSetting::parse(Some("/run/hdb/admin.sock")),
            AdminSocketSetting::Path(PathBuf::from("/run/hdb/admin.sock"))
        );
    }

    #[test]
    fn the_default_is_inside_the_data_directory_and_absent_in_memory() {
        let data = Path::new("/var/lib/hdb/data");
        assert_eq!(
            AdminSocketSetting::Default.resolve(Some(data)),
            Some(PathBuf::from("/var/lib/hdb/data/.s.hdb.admin"))
        );
        assert_eq!(AdminSocketSetting::Default.resolve(None), None);
        assert_eq!(AdminSocketSetting::Off.resolve(Some(data)), None);
        let named = AdminSocketSetting::Path(PathBuf::from("/run/hdb/admin.sock"));
        assert_eq!(named.resolve(None), Some(PathBuf::from("/run/hdb/admin.sock")));
        assert!(named.is_explicit() && !AdminSocketSetting::Default.is_explicit());
    }

    #[test]
    fn a_socket_mode_is_octal_permission_bits() {
        for (text, mode) in [
            ("770", 0o770),
            ("0770", 0o770),
            ("0o660", 0o660),
            ("777", 0o777),
            ("0", 0),
        ] {
            assert_eq!(parse_socket_mode(text), Ok(mode), "{text}");
        }
        for text in ["", "rwx", "888", "1777", "0o", "-1", "7 7 0"] {
            assert!(parse_socket_mode(text).is_err(), "{text}");
        }
    }

    #[cfg(unix)]
    mod on_unix {
        use super::super::*;
        use std::os::unix::fs::{FileTypeExt, PermissionsExt};
        use std::sync::Arc;

        fn private_dir() -> tempfile::TempDir {
            let dir = tempfile::tempdir().unwrap();
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
            dir
        }

        #[tokio::test]
        async fn the_socket_is_created_with_mode_0600() {
            let dir = private_dir();
            let path = dir.path().join(ADMIN_SOCKET_FILE);
            let _bound = bind_admin_socket(&path).unwrap();
            let metadata = std::fs::symlink_metadata(path).unwrap();
            assert!(metadata.file_type().is_socket());
            assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
            assert!(crate::admin::is_admin_socket_entry(ADMIN_SOCKET_FILE, &metadata));
            assert!(!crate::admin::is_admin_socket_entry("other.sock", &metadata));
        }

        #[tokio::test]
        async fn a_directory_writable_by_others_is_refused_and_nothing_is_created() {
            let dir = private_dir();
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
            let path = dir.path().join(ADMIN_SOCKET_FILE);
            let refused = bind_admin_socket(&path).err().expect("refused").to_string();
            assert!(
                refused.contains("writable by others") && refused.contains("chmod o-w"),
                "{refused}"
            );
            assert!(std::fs::symlink_metadata(path).is_err());
        }

        #[tokio::test]
        async fn a_stale_socket_is_replaced_and_a_listening_one_is_not() {
            let dir = private_dir();
            let path = dir.path().join(ADMIN_SOCKET_FILE);
            // A crashed server's socket: bound, then its listener gone, the file left.
            drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
            assert!(std::fs::symlink_metadata(&path).is_ok());
            let first = bind_admin_socket(&path).expect("the stale socket is replaced");
            // A second server must not take a socket the first still answers on.
            let refused = bind_admin_socket(&path).err().expect("refused").to_string();
            assert!(refused.contains("a server is listening"), "{refused}");
            drop(first);
        }

        #[tokio::test]
        async fn a_file_that_is_not_a_socket_is_left_alone() {
            let dir = private_dir();
            let path = dir.path().join(ADMIN_SOCKET_FILE);
            std::fs::write(&path, b"notes").unwrap();
            let refused = bind_admin_socket(&path).err().expect("refused").to_string();
            assert!(refused.contains("is not a socket"), "{refused}");
            assert_eq!(std::fs::read(path).unwrap(), b"notes");
        }

        fn serving() -> AdminServing {
            let database = Arc::new(crate::EmbeddedDatabase::new_in_memory().unwrap());
            let (_sender, receiver) = tokio::sync::watch::channel(database);
            AdminServing {
                database: receiver,
                auth: Arc::new(crate::protocol::postgres::auth::AuthManager::new(
                    crate::protocol::postgres::auth::AuthMethod::Trust,
                )),
                timeouts: crate::protocol::postgres::timeouts::ConnectionTimeouts::disabled(),
            }
        }

        fn store_in(dir: &Path) {
            std::fs::write(dir.join("CURRENT"), b"MANIFEST-000001\n").unwrap();
        }

        #[tokio::test]
        async fn off_and_an_in_memory_server_have_no_admin_socket() {
            let dir = private_dir();
            assert!(start_configured(&AdminSocketSetting::Off, Some(dir.path()), serving())
                .unwrap()
                .is_none());
            assert!(start_configured(&AdminSocketSetting::Default, None, serving())
                .unwrap()
                .is_none());
            assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());
        }

        #[tokio::test]
        async fn the_default_socket_is_in_the_data_directory_and_shutdown_removes_it() {
            let dir = private_dir();
            store_in(dir.path());
            let socket = start_configured(&AdminSocketSetting::Default, Some(dir.path()), serving())
                .unwrap()
                .expect("started");
            let path = default_socket_path(dir.path());
            assert_eq!(socket.path(), path);
            assert!(socket.is_bound());
            assert!(std::fs::symlink_metadata(&path).unwrap().file_type().is_socket());
            socket.shutdown().await;
            assert!(std::fs::symlink_metadata(&path).is_err());
        }

        #[tokio::test]
        async fn a_refused_default_socket_is_reported_and_a_refused_named_one_refuses_the_start() {
            let dir = private_dir();
            store_in(dir.path());
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
            let default = start_configured(&AdminSocketSetting::Default, Some(dir.path()), serving());
            assert!(matches!(default, Ok(None)), "the server goes on without it");
            let named = AdminSocketSetting::Path(dir.path().join("named.sock"));
            let refused = start_configured(&named, Some(dir.path()), serving())
                .err()
                .expect("a socket asked for by path is refused")
                .to_string();
            assert!(refused.contains("writable by others"), "{refused}");
        }

        #[tokio::test]
        async fn a_named_socket_outside_the_data_directory_does_not_wait_for_the_store() {
            let data = private_dir();
            let elsewhere = private_dir();
            let named = AdminSocketSetting::Path(elsewhere.path().join("admin.sock"));
            let socket = start_configured(&named, Some(data.path()), serving())
                .unwrap()
                .expect("started");
            assert!(socket.is_bound(), "no store in the data directory, yet it is bound");
            socket.shutdown().await;
        }

        #[tokio::test]
        async fn a_path_too_long_for_a_socket_is_refused_with_the_way_out() {
            let dir = private_dir();
            let path = dir.path().join("x".repeat(120));
            let refused = bind_admin_socket(&path).err().expect("refused").to_string();
            assert!(refused.contains("longer than a Unix socket's may be") && refused.contains("--admin-socket"));
        }
    }
}
