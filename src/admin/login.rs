//! How a session on the admin socket logs in.
//!
//! The admin socket is never `trust`. A peer that is the server's own
//! operating-system user may log in as a built-in superuser without a
//! password: the uid check is the authentication (peer authentication, as
//! PostgreSQL calls it). Every other login on the socket — another role
//! name, or root as the peer — goes through the password method the server
//! was started with; when that method is `trust` there is nothing to check
//! a password against, and the login is refused.

use super::{is_builtin_superuser, BOOTSTRAP_SUPERUSER};

/// What the admin socket does with a login.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminLogin {
    /// Accepted without a password: the peer is the server's user and the
    /// role is a built-in superuser.
    Peer,
    /// The server's configured password method decides.
    Password,
    /// Refused, with the message the client is told.
    Refuse(String),
}

/// The login of `role` on the admin socket, for a peer that is
/// (`peer_is_owner`) or is not the server's own user, on a server whose
/// configured method is trust (`method_is_trust`) or a password method.
pub fn admin_login(peer_is_owner: bool, role: &str, method_is_trust: bool) -> AdminLogin {
    if peer_is_owner && is_builtin_superuser(role) {
        return AdminLogin::Peer;
    }
    if !method_is_trust {
        return AdminLogin::Password;
    }
    let shown: String = role.chars().take(63).collect();
    let why = if peer_is_owner {
        format!("role \"{shown}\" is not the built-in superuser")
    } else {
        "the peer is not the operating-system user that runs the server".to_string()
    };
    AdminLogin::Refuse(format!(
        "the admin socket does not authenticate by trust: {why}, and this server has no password method to check \
         one. Log in as role \"{BOOTSTRAP_SUPERUSER}\" from the account that runs the server (no password), or start \
         the server with a password method (--auth scram-sha-256)"
    ))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn the_owner_logs_in_as_a_built_in_superuser_without_a_password() {
        for trust in [true, false] {
            assert_eq!(admin_login(true, "postgres", trust), AdminLogin::Peer);
            assert_eq!(admin_login(true, "helios", trust), AdminLogin::Peer);
        }
    }

    #[test]
    fn any_other_role_goes_through_the_password_method() {
        assert_eq!(admin_login(true, "ops", false), AdminLogin::Password);
        assert_eq!(admin_login(false, "ops", false), AdminLogin::Password);
        // Root is not the owner: even the built-in superuser needs its password.
        assert_eq!(admin_login(false, "postgres", false), AdminLogin::Password);
    }

    #[test]
    fn nothing_on_the_admin_socket_is_trusted() {
        let AdminLogin::Refuse(other_role) = admin_login(true, "ops", true) else {
            panic!("a role that is not built in must not be trusted");
        };
        assert!(
            other_role.contains("role \"ops\" is not the built-in superuser"),
            "{other_role}"
        );
        assert!(other_role.contains("--auth scram-sha-256"), "{other_role}");
        let AdminLogin::Refuse(root) = admin_login(false, "postgres", true) else {
            panic!("root must not be trusted as the built-in superuser");
        };
        assert!(
            root.contains("not the operating-system user that runs the server"),
            "{root}"
        );
    }
}
