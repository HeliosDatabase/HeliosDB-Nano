//! Who may administer a running server.
//!
//! # The rule
//!
//! A session is an **admin session** when one of these holds:
//!
//! * it arrived on the server's admin socket (a Unix socket only the server's
//!   operating-system user and root can reach, [`socket`]), its peer passed
//!   the uid check, and it logged in as a superuser role; or
//! * it arrived over TLS and logged in, by SCRAM or a password (never trust),
//!   as a superuser role.
//!
//! Everything else is not an admin session: a TCP connection without TLS,
//! any session authenticated by trust, the ordinary PostgreSQL and MySQL
//! sockets, an HTTP request, an MCP call.
//!
//! [`require_admin`] is the one place the rule is applied; it answers
//! SQLSTATE 42501 with a message that names the action and says how to
//! connect as an administrator. [`is_admin_session`] is the predicate.
//!
//! # The embedded handle is not restricted
//!
//! An application that opens the database in its own process
//! (`EmbeddedDatabase`) owns that process and the data directory: there is
//! nobody to protect the server from. Statements it runs through its handle
//! carry no origin ([`statement_origin`] is `None`) and are never refused by
//! this module. Only a session a listener accepted — or a request-scoped
//! backend, which the HTTP and MCP surfaces run every call on — has an
//! origin, and only those are checked.
//!
//! # What a session records
//!
//! [`SessionOrigin`]: the listener it arrived on and how it was
//! authenticated. The wire handler keeps it and publishes it on the session
//! once authentication succeeded; `pg_stat_activity` shows both, so an
//! operator sees who is administering.

pub mod client;
pub mod commands;
pub mod login;
pub mod peer;
mod session;
pub mod socket;

use crate::{Error, Result};

/// The built-in superuser a peer login on the admin socket uses.
pub const BOOTSTRAP_SUPERUSER: &str = "postgres";

/// The built-in superuser roles (they exist without a catalog record).
pub const BUILTIN_SUPERUSERS: [&str; 2] = [BOOTSTRAP_SUPERUSER, "helios"];

/// Whether `role` is one of the built-in superuser roles.
pub fn is_builtin_superuser(role: &str) -> bool {
    BUILTIN_SUPERUSERS.contains(&role)
}

/// Part of every refusal [`require_admin`] returns: what the wire maps to
/// SQLSTATE 42501 ([`is_admin_required_error`]).
pub const ADMIN_REQUIRED_MARKER: &str = "needs an administrator session";

/// The listener a session arrived on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listener {
    /// The server's admin socket.
    Admin,
    /// The PostgreSQL Unix socket (`--pg-socket-dir`).
    Unix,
    /// A TCP connection without TLS.
    Tcp,
    /// A TCP connection on TLS.
    Tls,
    /// A MySQL listener (TCP or Unix socket).
    Mysql,
    /// A request-scoped backend: an HTTP request or an MCP call.
    Request,
}

impl Listener {
    /// The name `pg_stat_activity.listener` shows.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Unix => "unix",
            Self::Tcp => "tcp",
            Self::Tls => "tls",
            Self::Mysql => "mysql",
            Self::Request => "request",
        }
    }

    /// How a refusal describes a session that arrived here.
    fn arrival(self) -> &'static str {
        match self {
            Self::Admin => "this session arrived on the admin socket",
            Self::Unix => "this session arrived on the PostgreSQL Unix socket, which is not the admin socket",
            Self::Tcp => "this session arrived on a TCP connection without TLS",
            Self::Tls => "this session arrived over TLS",
            Self::Mysql => "this session arrived on a MySQL listener",
            Self::Request => "this statement arrived through the HTTP API or MCP",
        }
    }
}

/// How a session was authenticated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthKind {
    /// The admin socket's peer check: the peer is the server's
    /// operating-system user.
    Peer,
    /// SCRAM-SHA-256.
    Scram,
    /// A cleartext password.
    Password,
    /// An MD5 password response.
    Md5,
    /// Nothing was checked: the role is the name the client sent.
    Trust,
}

impl AuthKind {
    /// The name `pg_stat_activity.auth_method` shows.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Peer => "peer",
            Self::Scram => "scram",
            Self::Password => "password",
            Self::Md5 => "md5",
            Self::Trust => "trust",
        }
    }

    /// The kind a login by the listener's configured `method` is.
    pub fn of_method(method: crate::protocol::postgres::auth::AuthMethod) -> Self {
        use crate::protocol::postgres::auth::AuthMethod;
        match method {
            AuthMethod::Trust => Self::Trust,
            AuthMethod::CleartextPassword => Self::Password,
            AuthMethod::Md5 => Self::Md5,
            AuthMethod::ScramSha256 => Self::Scram,
        }
    }

    /// Whether the client proved something: every kind but trust.
    pub fn proves_identity(self) -> bool {
        !matches!(self, Self::Trust)
    }
}

/// Where a session came from and how it logged in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionOrigin {
    pub listener: Listener,
    /// `None` until authentication succeeded.
    pub auth: Option<AuthKind>,
    /// The admin socket read the peer's credentials and accepted its uid.
    /// Always `false` on every other listener.
    pub peer_verified: bool,
    /// The admin socket's peer is the server's own operating-system user
    /// (not merely root): the one a peer login is open to.
    pub peer_is_owner: bool,
}

impl SessionOrigin {
    /// A session of `listener`, not authenticated yet.
    pub const fn new(listener: Listener) -> Self {
        Self {
            listener,
            auth: None,
            peer_verified: false,
            peer_is_owner: false,
        }
    }

    /// A session the admin socket accepted: its peer passed the uid check.
    pub const fn admin_socket(peer_is_owner: bool) -> Self {
        Self {
            listener: Listener::Admin,
            auth: None,
            peer_verified: true,
            peer_is_owner,
        }
    }

    /// A TCP session, on TLS or not.
    pub const fn tcp(tls: bool) -> Self {
        Self::new(if tls { Listener::Tls } else { Listener::Tcp })
    }

    /// A request-scoped backend (HTTP, MCP): nothing about its caller is
    /// known to the engine, so it is treated as trust.
    pub const fn request() -> Self {
        Self {
            listener: Listener::Request,
            auth: Some(AuthKind::Trust),
            peer_verified: false,
            peer_is_owner: false,
        }
    }

    /// A MySQL session before authentication completes.
    pub const fn mysql() -> Self {
        Self {
            listener: Listener::Mysql,
            auth: None,
            peer_verified: false,
            peer_is_owner: false,
        }
    }

    /// A MySQL session after authentication succeeded with `auth`.
    pub const fn mysql_authenticated(auth: AuthKind) -> Self {
        Self {
            listener: Listener::Mysql,
            auth: Some(auth),
            peer_verified: false,
            peer_is_owner: false,
        }
    }

    /// This origin with the role and whether it is a superuser, as
    /// [`require_admin`] reads it.
    pub fn info(self, role: impl Into<String>, superuser: bool) -> SessionInfo {
        SessionInfo {
            listener: self.listener,
            auth: self.auth,
            peer_verified: self.peer_verified,
            role: role.into(),
            superuser,
        }
    }
}

/// What the rule reads about a session, at the moment it is asked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionInfo {
    pub listener: Listener,
    /// `None`: not authenticated.
    pub auth: Option<AuthKind>,
    /// The admin socket accepted the peer's uid.
    pub peer_verified: bool,
    /// The role the session logged in as.
    pub role: String,
    /// That role is a superuser now (a built-in superuser, or a role whose
    /// record says `SUPERUSER`).
    pub superuser: bool,
}

/// Why a session is not an admin session; `None` when it is one.
fn refusal(session: &SessionInfo) -> Option<String> {
    let proved = session.auth.is_some_and(AuthKind::proves_identity);
    match session.listener {
        Listener::Admin if !session.peer_verified => {
            Some(format!("{}, but its peer was not verified", session.listener.arrival()))
        }
        Listener::Admin | Listener::Tls if !proved => Some(format!(
            "{} but was authenticated by trust (its role is only the name its client sent)",
            session.listener.arrival()
        )),
        Listener::Admin | Listener::Tls if !session.superuser => {
            Some(format!("role \"{}\" is not a superuser", session.role))
        }
        Listener::Admin | Listener::Tls => None,
        Listener::Unix | Listener::Tcp | Listener::Mysql | Listener::Request => {
            Some(session.listener.arrival().to_string())
        }
    }
}

/// The rule: whether `session` may administer the server (module docs).
pub fn is_admin_session(session: &SessionInfo) -> bool {
    refusal(session).is_none()
}

/// The refusal of `action` for `session` (what [`require_admin`] answers);
/// `None` when it is an admin session.
///
/// Every decision is a record of the audit log's `admin` class
/// (`crate::audit::sink`), written before the statement runs; when that write
/// fails under `[audit] on_error = "refuse"` the action is refused.
pub fn refusal_message(session: &SessionInfo, action: &str) -> Option<String> {
    let refused = refusal(session);
    // Nothing is built for the record while no log is installed.
    if crate::audit::sink::active().is_some() {
        let ctx = crate::audit::sink::Context {
            role: session.role.clone(),
            ..Default::default()
        };
        let what = format!("{action} (listener {})", session.listener.as_str());
        if let Err(e) = crate::audit::sink::record_admin(&ctx, &what, refused.is_some()) {
            return Some(format!(
                "permission denied to run {action}: the audit log could not record it ({e})"
            ));
        }
    }
    refused.map(|why| {
        format!(
            "permission denied to run {action}: {why}. {action} {ADMIN_REQUIRED_MARKER}: connect through the \
             server's admin socket as the operating-system user that runs the server (role \
             \"{BOOTSTRAP_SUPERUSER}\", no password), or over TLS as a superuser role that logs in with a password"
        )
    })
}

/// `Ok` when `session` is an admin session; otherwise the refusal of
/// `action` (SQLSTATE 42501 on the wire): what was refused, why this
/// session is not an administrator's, and how to connect as one.
pub fn require_admin(session: &SessionInfo, action: &str) -> Result<()> {
    refusal_message(session, action).map_or(Ok(()), |message| Err(Error::query_execution(message)))
}

/// Whether `error` is a refusal of [`require_admin`] (SQLSTATE 42501),
/// however the engine wrapped it on the way out.
pub fn is_admin_required_error(error: &Error) -> bool {
    error.to_string().contains(ADMIN_REQUIRED_MARKER)
}

/// The origin of the session the running statement belongs to; `None` for a
/// statement an embedded handle runs (module docs: not restricted).
pub fn statement_origin() -> Option<(SessionOrigin, String)> {
    let state = crate::session_scoped_state_tls()?;
    let origin = state.origin()?;
    Some((origin, state.username()))
}

/// [`require_admin`] for the statement that is running now, from inside the
/// engine: a statement of an embedded handle passes; one of a wire session
/// or a request is checked against the rule, with `role_is_superuser`
/// answering for a role that is not built in.
pub fn require_admin_for_statement(action: &str, role_is_superuser: impl FnOnce(&str) -> bool) -> Result<()> {
    let Some((origin, role)) = statement_origin() else {
        return Ok(());
    };
    let superuser = is_builtin_superuser(&role) || role_is_superuser(&role);
    require_admin(&origin.info(role, superuser), action)
}

/// Whether the directory entry `name` with `metadata` is a server's admin
/// socket: the one entry of a data directory that is not a regular file and
/// still belongs there.
pub fn is_admin_socket_entry(name: &str, metadata: &std::fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileTypeExt;
        name == socket::ADMIN_SOCKET_FILE && metadata.file_type().is_socket()
    }
    #[cfg(not(unix))]
    {
        let _ = (name, metadata);
        false
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn info(listener: Listener, auth: Option<AuthKind>, peer_verified: bool, superuser: bool) -> SessionInfo {
        SessionInfo {
            listener,
            auth,
            peer_verified,
            role: "ops".to_string(),
            superuser,
        }
    }

    #[test]
    fn the_admin_socket_with_a_verified_peer_and_a_superuser_is_an_admin_session() {
        for auth in [AuthKind::Peer, AuthKind::Scram, AuthKind::Password, AuthKind::Md5] {
            assert!(
                is_admin_session(&info(Listener::Admin, Some(auth), true, true)),
                "{auth:?}"
            );
        }
    }

    #[test]
    fn the_admin_socket_refuses_a_role_that_is_no_superuser_and_an_unverified_peer() {
        let plain = info(Listener::Admin, Some(AuthKind::Scram), true, false);
        let error = require_admin(&plain, "SWITCHOVER").unwrap_err().to_string();
        assert!(error.contains("role \"ops\" is not a superuser"), "{error}");
        assert!(!is_admin_session(&info(
            Listener::Admin,
            Some(AuthKind::Peer),
            false,
            true
        )));
        assert!(!is_admin_session(&info(
            Listener::Admin,
            Some(AuthKind::Trust),
            true,
            true
        )));
        assert!(!is_admin_session(&info(Listener::Admin, None, true, true)));
    }

    #[test]
    fn tls_with_scram_or_a_password_and_a_superuser_is_an_admin_session() {
        for auth in [AuthKind::Scram, AuthKind::Password, AuthKind::Md5] {
            assert!(
                is_admin_session(&info(Listener::Tls, Some(auth), false, true)),
                "{auth:?}"
            );
            assert!(
                !is_admin_session(&info(Listener::Tls, Some(auth), false, false)),
                "{auth:?}"
            );
        }
    }

    #[test]
    fn tls_with_trust_is_not_an_admin_session() {
        let trust = info(Listener::Tls, Some(AuthKind::Trust), false, true);
        let error = require_admin(&trust, "pg_promote()").unwrap_err().to_string();
        assert!(error.contains("authenticated by trust"), "{error}");
    }

    #[test]
    fn every_other_listener_is_refused_whatever_the_role_and_the_login() {
        for listener in [Listener::Tcp, Listener::Unix, Listener::Mysql, Listener::Request] {
            for auth in [
                AuthKind::Peer,
                AuthKind::Scram,
                AuthKind::Password,
                AuthKind::Md5,
                AuthKind::Trust,
            ] {
                let session = info(listener, Some(auth), true, true);
                assert!(!is_admin_session(&session), "{listener:?} {auth:?}");
            }
        }
    }

    #[test]
    fn the_refusal_names_the_action_and_how_to_connect_and_is_recognised() {
        let session = info(Listener::Tcp, Some(AuthKind::Trust), false, true);
        let error = require_admin(&session, "SWITCHOVER CHECK").unwrap_err();
        let text = error.to_string();
        assert!(text.contains("permission denied to run SWITCHOVER CHECK"), "{text}");
        assert!(text.contains("TCP connection without TLS"), "{text}");
        assert!(
            text.contains("admin socket") && text.contains("over TLS as a superuser"),
            "{text}"
        );
        assert!(is_admin_required_error(&error));
        assert!(!is_admin_required_error(&Error::query_execution("permission denied")));
    }

    #[test]
    fn a_statement_with_no_session_is_the_embedded_handle_and_passes() {
        // No scoped state is installed on this thread: the embedded case.
        assert!(statement_origin().is_none());
        assert!(require_admin_for_statement("SET NODE ALIAS", |_| false).is_ok());
    }

    #[test]
    fn a_statement_of_a_session_is_checked_against_its_published_origin() {
        let state = crate::session::scoped::SessionScopedState::new_for_engine(u64::MAX - 11);
        let _installed = crate::SessionScopedStateGuard::install(std::sync::Arc::clone(&state));
        // A wire session that has published nothing yet is not an embedded
        // handle's statement... but it has no origin either: only a published
        // origin restricts.
        assert!(require_admin_for_statement("SET NODE ALIAS", |_| false).is_ok());

        state.set_username("postgres");
        state.set_origin(SessionOrigin {
            auth: Some(AuthKind::Trust),
            ..SessionOrigin::tcp(false)
        });
        let refused = require_admin_for_statement("SET NODE ALIAS", |_| true).unwrap_err();
        assert!(is_admin_required_error(&refused), "{refused}");
        assert!(
            refused.to_string().contains("permission denied to run SET NODE ALIAS"),
            "{refused}"
        );

        state.set_origin(SessionOrigin::mysql());
        assert!(require_admin_for_statement("SET NODE ALIAS", |_| true).is_err());

        state.set_origin(SessionOrigin {
            auth: Some(AuthKind::Peer),
            ..SessionOrigin::admin_socket(true)
        });
        assert!(
            require_admin_for_statement("SET NODE ALIAS", |_| false).is_ok(),
            "the built-in superuser"
        );
        state.set_username("ops");
        assert!(require_admin_for_statement("SET NODE ALIAS", |_| false).is_err());
        assert!(require_admin_for_statement("SET NODE ALIAS", |role| role == "ops").is_ok());
    }

    #[test]
    fn a_request_scoped_backend_is_never_an_administrators() {
        let state = crate::session::scoped::SessionScopedState::new_request_scoped(u64::MAX - 12);
        assert_eq!(state.origin(), Some(SessionOrigin::request()));
        let _installed = crate::SessionScopedStateGuard::install(state);
        let refused = require_admin_for_statement("SET NODE ALIAS", |_| true).unwrap_err();
        assert!(refused.to_string().contains("HTTP API or MCP"), "{refused}");
    }

    #[test]
    fn the_listener_and_login_names_are_the_documented_ones() {
        let listeners: Vec<&str> = [
            Listener::Admin,
            Listener::Unix,
            Listener::Tcp,
            Listener::Tls,
            Listener::Mysql,
            Listener::Request,
        ]
        .iter()
        .map(|listener| listener.as_str())
        .collect();
        assert_eq!(listeners, ["admin", "unix", "tcp", "tls", "mysql", "request"]);
        assert_eq!(AuthKind::Peer.as_str(), "peer");
        assert_eq!(AuthKind::Scram.as_str(), "scram");
        assert_eq!(AuthKind::Password.as_str(), "password");
        assert!(is_builtin_superuser("postgres") && is_builtin_superuser("helios") && !is_builtin_superuser("ops"));
    }
}
