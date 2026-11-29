//! The connection handler's part of server administration (`crate::admin`):
//! the admin socket's login, publishing where a session came from, and the
//! gate of the server-control statements this handler answers itself.

use super::{PgConnectionHandler, StartupError, StartupResult};
use crate::admin::login::{admin_login, AdminLogin};
use crate::admin::{AuthKind, Listener};
use crate::protocol::postgres::auth::AuthMethod;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

impl<S> PgConnectionHandler<S>
where
    S: AsyncReadExt + AsyncWriteExt + Unpin,
{
    /// The admin socket's login for the role of the startup packet, before
    /// the listener's configured method is asked. `Ok(true)`: the peer is the
    /// server's own user and logged in as a built-in superuser — accepted
    /// without a password, AuthenticationOk sent. `Ok(false)`: the configured
    /// method decides (every other listener; a role with a password on the
    /// admin socket). A login the socket would have to trust is refused
    /// (FATAL 28000).
    pub(super) async fn admin_socket_login(&mut self) -> StartupResult<bool> {
        if self.admin.listener != Listener::Admin {
            return Ok(false);
        }
        let role = self.username.clone().unwrap_or_default();
        let trust = matches!(self.auth_manager.method(), AuthMethod::Trust);
        match admin_login(self.admin.peer_is_owner, &role, trust) {
            AdminLogin::Peer => {
                self.authenticated = true;
                self.admin.auth = Some(AuthKind::Peer);
                self.send_auth_ok().await?;
                Ok(true)
            }
            AdminLogin::Password => Ok(false),
            AdminLogin::Refuse(message) => Err(StartupError::InvalidAuthorization(message)),
        }
    }

    /// Publish where this session came from and how it logged in, once it is
    /// authenticated: `pg_stat_activity` shows it, and a server-control
    /// statement the engine runs for this session is checked against it.
    pub(super) fn publish_origin(&mut self) {
        if self.admin.auth.is_none() {
            self.admin.auth = Some(AuthKind::of_method(self.auth_manager.method()));
        }
        let _ = self.database.set_session_origin(self.session_id, self.admin);
    }

    /// `SET NODE ALIAS …` in the simple protocol: an administrator's
    /// statement, run by the engine. `Ok(true)` when `sql` was one and was
    /// answered. (It used to be acknowledged like a session parameter, with
    /// no effect.)
    #[cfg(feature = "ha-tier1")]
    pub(super) async fn answer_set_node_alias(&mut self, sql: &str) -> crate::Result<bool> {
        if !crate::sql::Parser::is_set_node_alias(sql) {
            return Ok(false);
        }
        let answer = match self.admin_denial("SET NODE ALIAS") {
            Some(message) => Err((crate::network::protocol::sqlstate::INSUFFICIENT_PRIVILEGE, message)),
            None => self
                .database
                .run_set_node_alias(sql)
                .map_err(|error| (super::sqlstate_for_error(&error), error.to_string())),
        };
        match answer {
            Ok(()) => {
                self.send_command_complete("SET").await?;
                self.send_ready_for_query().await?;
            }
            Err((code, message)) => self.send_error("ERROR", code, &message, None, None).await?,
        }
        Ok(true)
    }

    /// Without `ha-tier1` there is no such statement.
    #[cfg(not(feature = "ha-tier1"))]
    pub(super) async fn answer_set_node_alias(&mut self, _sql: &str) -> crate::Result<bool> {
        Ok(false)
    }

    /// Why this session may not run the server-control statement `action`
    /// (the 42501 message), or `None` when it is an admin session.
    pub(super) fn admin_denial(&self, action: &str) -> Option<String> {
        let role = self.username.as_deref().unwrap_or_default();
        let superuser = self.database.role_is_superuser(role);
        crate::admin::refusal_message(&self.admin.info(role, superuser), action)
    }
}

/// Serve a connection the admin socket accepted (`crate::admin::socket`):
/// its peer passed the uid check, `peer_is_owner` says whether it is the
/// server's own user. Registered like every listener's session, so a fence
/// or a promotion ends it too.
#[cfg(unix)]
pub async fn handle_connection_admin(
    database: std::sync::Arc<crate::EmbeddedDatabase>,
    mut stream: tokio::net::UnixStream,
    auth_manager: std::sync::Arc<crate::protocol::postgres::auth::AuthManager>,
    timeouts: crate::protocol::postgres::timeouts::ConnectionTimeouts,
    ticket: crate::protocol::postgres::sessions::SessionTicket,
    peer_is_owner: bool,
) -> crate::Result<()> {
    let max_connections = database.storage.config().server.max_connections;
    let policy = super::ConnectionPolicy::at_accept(timeouts, max_connections);
    // A client that connects and leaves without a byte only asked whether a
    // server listens here (`crate::admin::client::locate`): no session, no
    // error. The four bytes read are the startup packet's length, which the
    // handler takes from its buffer.
    let mut length = [0_u8; 4];
    let mut filled = 0;
    while let Some(rest) = length.get_mut(filled..).filter(|rest| !rest.is_empty()) {
        let read = match policy.auth_deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, stream.read(rest)).await {
                Ok(read) => read,
                Err(_elapsed) => return Ok(()),
            },
            None => stream.read(rest).await,
        };
        match read {
            Ok(0) if filled == 0 => return Ok(()),
            Ok(0) => return Err(crate::Error::network("the client left inside its startup packet")),
            Ok(count) => filled += count,
            Err(error) => return Err(crate::Error::network(format!("Failed to read startup length: {error}"))),
        }
    }
    let mut handler = PgConnectionHandler::new_unix(stream, database, auth_manager).with_connection_policy(policy);
    handler.buffer.extend_from_slice(&length);
    handler.admin = crate::admin::SessionOrigin::admin_socket(peer_is_owner);
    handler.attach_session_ticket(ticket);
    handler.handle().await
}
