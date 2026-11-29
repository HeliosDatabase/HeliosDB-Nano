//! The admin socket's peer check: who is on the other end of an accepted
//! connection, and whether that user may talk to the server at all.
//!
//! The kernel reports the peer's credentials for a Unix socket (`SO_PEERCRED`
//! on Linux, `getpeereid` on macOS and the BSDs). A peer whose uid is the
//! server's own, or root, goes on to log in; any other peer is disconnected
//! before the server answers a single protocol byte.

/// What the uid check says about a peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerVerdict {
    /// The peer is the server's own operating-system user: it may log in as
    /// the built-in superuser without a password.
    Owner,
    /// The peer is root (and the server is not): it may log in with a role's
    /// password.
    Root,
    /// Anybody else: disconnected.
    Refused,
}

impl PeerVerdict {
    /// Whether the peer may go on to log in.
    pub fn accepted(self) -> bool {
        !matches!(self, Self::Refused)
    }

    /// Whether the peer is the server's own user.
    pub fn is_owner(self) -> bool {
        matches!(self, Self::Owner)
    }
}

/// The uid comparison itself: `peer_uid` against the server's `server_uid`.
pub fn peer_verdict(peer_uid: u32, server_uid: u32) -> PeerVerdict {
    if peer_uid == server_uid {
        PeerVerdict::Owner
    } else if peer_uid == 0 {
        PeerVerdict::Root
    } else {
        PeerVerdict::Refused
    }
}

/// The effective uid this process runs as.
#[cfg(unix)]
pub fn server_uid() -> u32 {
    // SAFETY: geteuid takes no pointers and has no preconditions.
    unsafe { libc::geteuid() }
}

/// The uid of the peer of `stream`, as the kernel reports it.
#[cfg(unix)]
pub fn peer_uid(stream: &tokio::net::UnixStream) -> std::io::Result<u32> {
    stream.peer_cred().map(|credentials| credentials.uid())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn the_servers_own_user_is_the_owner() {
        assert_eq!(peer_verdict(1000, 1000), PeerVerdict::Owner);
        // A server that runs as root: root is its owner, not "root as a guest".
        assert_eq!(peer_verdict(0, 0), PeerVerdict::Owner);
        assert!(peer_verdict(1000, 1000).accepted() && peer_verdict(1000, 1000).is_owner());
    }

    #[test]
    fn root_is_accepted_but_is_not_the_owner() {
        let root = peer_verdict(0, 1000);
        assert_eq!(root, PeerVerdict::Root);
        assert!(root.accepted() && !root.is_owner());
    }

    #[test]
    fn any_other_uid_is_refused() {
        for (peer, server) in [(1001, 1000), (1000, 1001), (65534, 1000), (1, 0), (u32::MAX, 1000)] {
            let verdict = peer_verdict(peer, server);
            assert_eq!(verdict, PeerVerdict::Refused, "{peer} against {server}");
            assert!(!verdict.accepted() && !verdict.is_owner());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_kernel_reports_this_process_as_the_peer_of_its_own_socket() {
        let (a, _b) = tokio::net::UnixStream::pair().unwrap();
        assert_eq!(peer_uid(&a).unwrap(), server_uid());
        assert_eq!(peer_verdict(peer_uid(&a).unwrap(), server_uid()), PeerVerdict::Owner);
    }
}
