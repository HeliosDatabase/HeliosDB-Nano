//! PostgreSQL protocol handler
//!
//! This module implements the PostgreSQL wire protocol handler that processes
//! client messages and generates appropriate responses.

use crate::{EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

/// PostgreSQL's wording for a `SHOW` / `current_setting()` of a parameter this
/// server does not know (`guc.c`: `unrecognized configuration parameter "x"`).
///
/// Marker-const discipline (sprinter 59b989cf7d7e): the single emitter
/// [`PgConnectionHandler::resolve_show_parameter`] writes it and
/// [`sqlstate_for_query_execution_message`] maps it to `42704
/// undefined_object`, so the two cannot drift. Lower-case, because the
/// classifier matches it against the lower-cased message.
pub(super) const UNRECOGNIZED_GUC_PREFIX: &str = "unrecognized configuration parameter";

/// Case-insensitive prefix check without allocating a new String.
#[inline]
pub(super) fn starts_with_icase(s: &str, prefix: &str) -> bool {
    // Safety: length is checked on the left side of &&
    #[allow(clippy::indexing_slicing)]
    {
        s.len() >= prefix.len() && s.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
    }
}

/// True if the statement is a CTE (`WITH …` / `WITH RECURSIVE …`). These are
/// almost always row-returning (`WITH … SELECT`) but do not start with
/// `SELECT`, so the SELECT-prefix routing in both query paths used to misroute
/// them to the command path and silently return zero rows over the wire
/// (Token Dashboard #3). The trailing-char guard rejects `WITHIN` / `WITHOUT`.
#[inline]
pub(super) fn starts_with_cte(s: &str) -> bool {
    let t = s.trim_start();
    starts_with_icase(t, "WITH")
        && t.as_bytes()
            .get(4)
            .map_or(true, |c| !c.is_ascii_alphanumeric() && *c != b'_')
}

/// What a recognised transaction-control statement asks for.
///
/// See [`classify_transaction_control`] for why this is a shared type rather
/// than a fourth `bool`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxnControl {
    /// `BEGIN [WORK | TRANSACTION] [ … ]` / `START TRANSACTION [ … ]`.
    /// The trailing text (isolation level, access mode) is parsed by the
    /// caller — this only answers "is this a BEGIN?".
    Begin,
    /// `COMMIT [WORK | TRANSACTION] [AND [NO] CHAIN]` and its synonym
    /// `END [WORK | TRANSACTION] [AND [NO] CHAIN]`.
    Commit {
        /// `AND CHAIN`: commit, then immediately start a new transaction with
        /// the same characteristics.
        chain: bool,
    },
    /// `ROLLBACK [WORK | TRANSACTION] [AND [NO] CHAIN]` and its synonym
    /// `ABORT [WORK | TRANSACTION] [AND [NO] CHAIN]`.
    Rollback {
        /// `AND CHAIN`: roll back, then immediately start a new transaction.
        chain: bool,
    },
    /// `ROLLBACK [WORK | TRANSACTION] TO [SAVEPOINT] <name>`.
    ///
    /// Recognised so it can never be mistaken for a plain `ROLLBACK` — it is
    /// NOT a transaction boundary. Every caller deliberately routes it to the
    /// ordinary executor, which owns the savepoint stack
    /// (`LogicalPlan::RollbackToSavepoint`).
    RollbackToSavepoint,
}

impl TxnControl {
    /// True for the three statements that open or close a transaction, i.e.
    /// everything a caller must intercept before the SQL executor sees it.
    ///
    /// `ROLLBACK TO SAVEPOINT` is deliberately excluded: intercepting it would
    /// turn a partial rollback into a full one.
    #[inline]
    pub(crate) fn is_boundary(self) -> bool {
        !matches!(self, TxnControl::RollbackToSavepoint)
    }
}

/// Classify a transaction-control statement — the ONE implementation.
///
/// # Why this exists
///
/// Four independent copies of this rule used to live in the tree
/// (`EmbeddedDatabase::is_transaction_control`,
/// `EmbeddedDatabase::handle_transaction_control_for_session`, the simple-query
/// arms of `PgConnectionHandler::handle_single_query`, and the extended-Execute
/// guard in `handler_extended.rs`). All four prefix-matched
/// `BEGIN`/`START TRANSACTION` but used an EXACT `eq_ignore_ascii_case` for
/// `COMMIT` and `ROLLBACK`, so every ordinary PostgreSQL spelling missed:
///
/// * `END` — sqlparser 0.53 maps it to `Statement::Commit`, and PostgreSQL
///   documents it as a synonym for `COMMIT`. **`END;` did not commit.**
/// * `COMMIT WORK` / `COMMIT TRANSACTION` / `ROLLBACK WORK` /
///   `ROLLBACK TRANSACTION` — the SQL-standard spellings.
/// * `ABORT` — PostgreSQL's synonym for `ROLLBACK`.
///
/// A miss fell through to the SQL executor, which has no `Commit` operator, so
/// the user got `Operator not yet implemented: Commit` — a loud but
/// internal-looking error from a statement whose whole job is the transaction
/// boundary. That is the one place a database cannot be approximate.
///
/// # What it accepts
///
/// ```text
/// BEGIN   [ WORK | TRANSACTION ] [ … ]
/// START   TRANSACTION [ … ]
/// COMMIT  [ WORK | TRANSACTION ] [ AND [ NO ] CHAIN ]
/// END     [ WORK | TRANSACTION ] [ AND [ NO ] CHAIN ]
/// ROLLBACK[ WORK | TRANSACTION ] [ AND [ NO ] CHAIN ]
/// ABORT   [ WORK | TRANSACTION ] [ AND [ NO ] CHAIN ]
/// ROLLBACK[ WORK | TRANSACTION ] TO [ SAVEPOINT ] <name>
/// ```
///
/// Anything else returns `None` and is left to the executor. In particular
/// `COMMIT PREPARED 'gid'` / `ROLLBACK PREPARED 'gid'` (two-phase commit, which
/// this engine does not implement) are NOT classified: silently treating them
/// as a local COMMIT would be the worst possible answer.
///
/// Tokens are split on ASCII whitespace **and `;`**, which preserves the
/// pre-existing behaviour of the callers' `trim_end_matches(';')` — including
/// the historical quirk that `BEGIN; …` classifies as `BEGIN`.
/// Does `tail` — the whitespace/`;`-separated tokens that follow
/// `ROLLBACK [WORK|TRANSACTION] TO [SAVEPOINT]` — spell exactly ONE savepoint
/// name?
///
/// One bare token is the ordinary case. More than one is accepted only for a
/// DOUBLE-QUOTED identifier, which may legally contain whitespace
/// (`ROLLBACK TO SAVEPOINT "my sp"`). This classifier never returns the name —
/// the executor's real parser does that — so rejoining the tokens with single
/// spaces is enough to decide well-formedness.
fn is_one_savepoint_name(tail: &[&str]) -> bool {
    let Some(first) = tail.first() else {
        // No name at all: `ROLLBACK TO` / `ROLLBACK TO SAVEPOINT`.
        return false;
    };
    if !first.starts_with('"') {
        return tail.len() == 1;
    }
    is_quoted_identifier(&tail.join(" "))
}

/// A complete PostgreSQL double-quoted identifier and NOTHING else: an opening
/// `"`, a body in which `""` is an escaped quote, and a closing `"` at the very
/// end. An unterminated quote, or anything after the closing one, is not
/// something this classifier should guess at.
fn is_quoted_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    if chars.next() != Some('"') {
        return false;
    }
    let mut closed = false;
    while let Some(c) = chars.next() {
        if c != '"' {
            continue;
        }
        if chars.clone().next() == Some('"') {
            // `""` inside the body is an escaped quote, not the terminator.
            chars.next();
            continue;
        }
        closed = true;
        break;
    }
    closed && chars.next().is_none()
}

pub(crate) fn extract_begin_modes_sql(
    sql: &str,
) -> std::result::Result<crate::session::isolation::TransactionModes, String> {
    fn strip_icase<'a>(s: &'a str, p: &str) -> Option<&'a str> {
        let head = s.get(..p.len())?;
        if head.eq_ignore_ascii_case(p) {
            s.get(p.len()..)
        } else {
            None
        }
    }
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let rest = if let Some(after) = strip_icase(trimmed, "BEGIN") {
        let after = after.trim_start();
        if let Some(w) = strip_icase(after, "TRANSACTION") {
            w.trim_start()
        } else if let Some(w) = strip_icase(after, "WORK") {
            w.trim_start()
        } else {
            after
        }
    } else if let Some(after) = strip_icase(trimmed, "START") {
        let after = after.trim_start();
        strip_icase(after, "TRANSACTION")
            .map(str::trim_start)
            .ok_or_else(|| "syntax error in START TRANSACTION".to_string())?
    } else {
        ""
    };
    crate::session::isolation::parse_transaction_modes_strict(rest)
}

pub(crate) fn classify_transaction_control(sql: &str) -> Option<TxnControl> {
    let mut words = sql
        .split(|c: char| c.is_ascii_whitespace() || c == ';')
        .filter(|w| !w.is_empty());
    let first = words.next()?;

    // BEGIN / START TRANSACTION keep the historical "first word wins"
    // behaviour: everything after them is an isolation-level / access-mode
    // clause that each caller parses for itself.
    if first.eq_ignore_ascii_case("BEGIN") {
        // SpecTX `BEGIN PROPOSAL ...` manages its own isolated branch and is not a plain SQL txn.
        if words.next().is_some_and(|w| w.eq_ignore_ascii_case("PROPOSAL")) {
            return None;
        }
        return Some(TxnControl::Begin);
    }
    if first.eq_ignore_ascii_case("START") {
        return match words.next() {
            Some(w) if w.eq_ignore_ascii_case("TRANSACTION") => Some(TxnControl::Begin),
            _ => None,
        };
    }

    let is_rollback = if first.eq_ignore_ascii_case("COMMIT") || first.eq_ignore_ascii_case("END") {
        false
    } else if first.eq_ignore_ascii_case("ROLLBACK") || first.eq_ignore_ascii_case("ABORT") {
        true
    } else {
        return None;
    };

    let finish = |chain: bool| {
        Some(if is_rollback {
            TxnControl::Rollback { chain }
        } else {
            TxnControl::Commit { chain }
        })
    };

    // Optional noise word: [ WORK | TRANSACTION ].
    let mut next = words.next();
    if let Some(w) = next {
        if w.eq_ignore_ascii_case("WORK") || w.eq_ignore_ascii_case("TRANSACTION") {
            next = words.next();
        }
    }

    match next {
        // Bare `COMMIT` / `END TRANSACTION` / `ROLLBACK WORK` / `ABORT`.
        None => finish(false),
        // `ROLLBACK [WORK|TRANSACTION] TO [SAVEPOINT] <name>` — a savepoint
        // operation. `COMMIT TO …` is not SQL, so this arm is rollback-only.
        Some(w) if is_rollback && w.eq_ignore_ascii_case("TO") => {
            let mut tail: Vec<&str> = words.by_ref().collect();
            if tail.first().is_some_and(|w| w.eq_ignore_ascii_case("SAVEPOINT")) {
                tail.remove(0);
            }
            // sprinter 37a5968e7698 (HDB-008 NIT 8): the tail used to have to be
            // exactly ONE whitespace token, so a DOUBLE-QUOTED savepoint name
            // containing a space — `ROLLBACK TO SAVEPOINT "my sp"`, which
            // tokenizes as `"my` + `sp"` — was rejected as trailing junk. An
            // unclassified statement is not recognised as the sanctioned way out
            // of an aborted block (`handle_single_query`'s savepoint-recovery
            // arm keys on this classification), so such a savepoint could not
            // recover one, and it was tagged `OK 0` instead of `ROLLBACK`.
            if is_one_savepoint_name(&tail) {
                Some(TxnControl::RollbackToSavepoint)
            } else {
                None
            }
        }
        // `AND [ NO ] CHAIN`.
        Some(w) if w.eq_ignore_ascii_case("AND") => {
            let mut chain = true;
            let mut tail = words.next()?;
            if tail.eq_ignore_ascii_case("NO") {
                chain = false;
                tail = words.next()?;
            }
            if !tail.eq_ignore_ascii_case("CHAIN") || words.next().is_some() {
                return None;
            }
            finish(chain)
        }
        // `COMMIT PREPARED 'gid'`, `ROLLBACK PREPARED 'gid'`, or anything else
        // we do not understand: deliberately unclassified.
        Some(_) => None,
    }
}

#[cfg(test)]
mod txn_control_classifier_tests {
    //! Task #104. These pin the CLASSIFICATION; the wire behaviour it produces
    //! is pinned in `wire_tests.rs`
    //! (`wire_standard_transaction_control_spellings_reach_the_boundary`,
    //! `wire_commit_and_chain_opens_the_next_transaction`,
    //! `wire_rollback_to_savepoint_does_not_end_the_transaction`).
    use super::{classify_transaction_control as classify, TxnControl};

    const COMMIT: TxnControl = TxnControl::Commit { chain: false };
    const ROLLBACK: TxnControl = TxnControl::Rollback { chain: false };

    #[test]
    fn the_spellings_that_used_to_miss_now_classify() {
        // Every one of these fell through to the SQL executor before the
        // collapse, producing `Operator not yet implemented: Commit`.
        for sql in [
            "END",
            "end;",
            "END WORK",
            "END TRANSACTION",
            "COMMIT WORK",
            "COMMIT TRANSACTION",
        ] {
            assert_eq!(classify(sql), Some(COMMIT), "`{sql}` must classify as COMMIT");
        }
        for sql in [
            "ABORT",
            "abort;",
            "ABORT WORK",
            "ROLLBACK WORK",
            "ROLLBACK TRANSACTION",
            "ROLLBACK TRANSACTION AND NO CHAIN",
        ] {
            assert_eq!(classify(sql), Some(ROLLBACK), "`{sql}` must classify as ROLLBACK");
        }
    }

    #[test]
    fn the_canonical_spellings_are_unchanged() {
        assert_eq!(classify("COMMIT"), Some(COMMIT));
        assert_eq!(classify("  commit ; "), Some(COMMIT));
        assert_eq!(classify("ROLLBACK"), Some(ROLLBACK));
        assert_eq!(classify("BEGIN"), Some(TxnControl::Begin));
        assert_eq!(classify("BEGIN;"), Some(TxnControl::Begin));
        assert_eq!(
            classify("begin transaction isolation level serializable"),
            Some(TxnControl::Begin)
        );
        assert_eq!(classify("START TRANSACTION"), Some(TxnControl::Begin));
        assert_eq!(classify("START TRANSACTION READ ONLY"), Some(TxnControl::Begin));
        // Historical quirk of the four `trim_end_matches(';')` copies, kept so
        // the collapse is behaviour-preserving.
        assert_eq!(classify("BEGIN; INSERT INTO t VALUES (1)"), Some(TxnControl::Begin));
    }

    #[test]
    fn and_chain_is_carried_not_swallowed() {
        assert_eq!(classify("COMMIT AND CHAIN"), Some(TxnControl::Commit { chain: true }));
        assert_eq!(
            classify("COMMIT WORK AND CHAIN"),
            Some(TxnControl::Commit { chain: true })
        );
        assert_eq!(classify("COMMIT AND NO CHAIN"), Some(COMMIT));
        assert_eq!(
            classify("ROLLBACK AND CHAIN"),
            Some(TxnControl::Rollback { chain: true })
        );
        assert_eq!(classify("ROLLBACK AND NO CHAIN"), Some(ROLLBACK));
    }

    #[test]
    fn rollback_to_savepoint_is_recognised_but_is_not_a_boundary() {
        for sql in [
            "ROLLBACK TO sp1",
            "ROLLBACK TO SAVEPOINT sp1",
            "rollback work to savepoint sp1;",
            "ROLLBACK TRANSACTION TO SAVEPOINT sp1",
        ] {
            assert_eq!(
                classify(sql),
                Some(TxnControl::RollbackToSavepoint),
                "`{sql}` must classify as a savepoint rollback"
            );
            assert!(
                !classify(sql).expect("classified").is_boundary(),
                "`{sql}` must NOT be a boundary: intercepting it turns a partial rollback into a full one"
            );
        }
    }

    /// sprinter 37a5968e7698 (HDB-008 NIT 8): a DOUBLE-QUOTED savepoint name may
    /// contain whitespace, and the classifier used to reject every such
    /// statement as trailing junk — so `ROLLBACK TO SAVEPOINT "my sp"` was not
    /// recognised as the sanctioned way out of an aborted block and got the
    /// `OK 0` command tag instead of `ROLLBACK`.
    #[test]
    fn a_quoted_savepoint_name_with_a_space_still_classifies() {
        for sql in [
            r#"ROLLBACK TO SAVEPOINT "my sp""#,
            r#"ROLLBACK TO "my sp""#,
            r#"rollback work to savepoint "my sp";"#,
            r#"ROLLBACK TO SAVEPOINT "sp1""#,
            // `""` inside the body is an escaped quote, not the terminator.
            r#"ROLLBACK TO SAVEPOINT "a""b c""#,
        ] {
            assert_eq!(
                classify(sql),
                Some(TxnControl::RollbackToSavepoint),
                "`{sql}` must classify as a savepoint rollback"
            );
        }

        // Still not guessed at: no name, an unterminated quote, or junk after
        // the closing quote.
        for sql in [
            "ROLLBACK TO",
            "ROLLBACK TO SAVEPOINT",
            r#"ROLLBACK TO SAVEPOINT "my sp"#,
            r#"ROLLBACK TO SAVEPOINT "my sp" extra"#,
            "ROLLBACK TO SAVEPOINT sp1 extra",
        ] {
            assert_eq!(classify(sql), None, "`{sql}` must be left to the executor's parser");
        }
    }

    #[test]
    fn statements_we_do_not_implement_are_left_to_the_executor() {
        // Two-phase commit: silently treating these as a local COMMIT/ROLLBACK
        // would be the worst possible answer.
        assert_eq!(classify("COMMIT PREPARED 'gid'"), None);
        assert_eq!(classify("ROLLBACK PREPARED 'gid'"), None);
        assert_eq!(classify("PREPARE TRANSACTION 'gid'"), None);
        // Not transaction control at all.
        assert_eq!(classify("SELECT 1"), None);
        assert_eq!(classify(""), None);
        assert_eq!(classify("   "), None);
        assert_eq!(classify("SAVEPOINT sp1"), None);
        assert_eq!(classify("RELEASE SAVEPOINT sp1"), None);
        assert_eq!(classify("START"), None);
        assert_eq!(classify("ROLLBACK TO"), None);
        // Word-boundary: a name that merely starts with a keyword is not one.
        assert_eq!(classify("BEGINNER_REPORT"), None);
        assert_eq!(classify("COMMITTED"), None);
    }
}

use super::auth::{AuthManager, AuthMethod, ScramAuthState, ScramProofError};
use super::catalog::PgCatalog;
use super::messages::{
    AuthenticationMessage, BackendMessage, BackendMessageType, FieldDescription, FrontendMessage, TransactionStatus,
};
use super::prepared::PreparedStatementManager;
use super::ssl::SecureConnection;
use super::timeouts::{format_guc_duration_ms, ConnectionTimeouts, SessionActivity, GUC_DURATION_UNITS_HINT};
use bytes::{BufMut, BytesMut};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;

mod sql_std; // MERGE INTO and SQL cursors on the wire
#[cfg(unix)]
use tokio::net::UnixStream;

/// Why startup/authentication failed, carrying the SQLSTATE the client is
/// entitled to see (HDB-001).
///
/// Every credential rejection — cleartext, md5 and SCRAM alike, for a name that
/// exists and for one that does not — is `InvalidPassword` and reaches the wire
/// as PostgreSQL's own 28P01 `password authentication failed for user "..."`.
/// Only genuinely malformed protocol input stays 08P01.
#[derive(Debug)]
enum StartupError {
    Protocol(Error),
    /// The BARE wire message, e.g. `password authentication failed for user
    /// "alice"`. It is kept as a `String` rather than an `Error` because
    /// `Error::authentication` is an `Error::Protocol` whose `Display` prepends
    /// `Protocol error: `; carrying the error itself would ship that prefix to
    /// the client, which no PostgreSQL server emits.
    InvalidPassword(String),
    /// The `database` name in the startup packet (or, when that is absent, the
    /// `user` name PostgreSQL falls back to) names neither a reserved keyspace
    /// nor a registered tenant.
    ///
    /// sprinter c5afe5e41eac: this is raised ONLY after authentication, and it
    /// carries PostgreSQL's own SQLSTATE for the condition —
    /// ERRCODE_UNDEFINED_DATABASE / 3D000, not the 08P01 a generic protocol
    /// violation gets. Like `InvalidPassword` it holds the BARE wire message,
    /// so no `Protocol error: ` wrapper prefix reaches libpq.
    UndefinedDatabase(String),
    /// The tenant named by the requested database is already at its
    /// `max_connections` limit — sprinter d03de7fc3b22.
    ///
    /// Raised at the same post-authentication point as `UndefinedDatabase`, and
    /// for the same disclosure reason: a limit is a fact about a tenant the peer
    /// has just proved it may use. PostgreSQL answers ERRCODE_TOO_MANY_CONNECTIONS
    /// / 53300 here (`InitProcess`), which every pooler understands as "retry
    /// later" rather than "this backend is broken".
    TooManyConnections(String),
    /// The admin socket refused a login it will not take without a password
    /// (`crate::admin::login`): SQLSTATE 28000, the bare message.
    InvalidAuthorization(String),
    /// The authenticated role does not hold `CONNECT` on the database it asked
    /// for (42501). Raised after authentication, like the two above.
    InsufficientPrivilege(String),
    /// Per-role connection limit exceeded (`SQLSTATE 53400`).
    ConfigurationLimitExceeded(String),
    /// Invalid or unsupported startup parameter value (`SQLSTATE 22023`, e.g. non-UTF8 `client_encoding`).
    InvalidParameterValue(String),
    /// Audit log write refusal (`SQLSTATE 58030`).
    AuditRefused(String),
}

impl StartupError {
    /// `(error to log and return, SQLSTATE, EXACT message to put on the wire)`.
    ///
    /// The wire message is split out from the error deliberately: the log wants
    /// the full typed error, the client must see PostgreSQL's own text and
    /// nothing else.
    fn into_wire_error(self) -> (Error, &'static str, String) {
        match self {
            Self::Protocol(error) => {
                let wire_message = error.to_string();
                (
                    error,
                    crate::network::protocol::sqlstate::PROTOCOL_VIOLATION,
                    wire_message,
                )
            }
            Self::InvalidPassword(wire_message) => (
                Error::authentication(wire_message.clone()),
                crate::network::protocol::sqlstate::INVALID_PASSWORD,
                wire_message,
            ),
            Self::UndefinedDatabase(wire_message) => (
                // NOT `Error::authentication`: by the time this is raised the
                // peer HAS authenticated. The catalogue lookup is what failed.
                Error::query_execution(wire_message.clone()),
                crate::network::protocol::sqlstate::INVALID_CATALOG_NAME,
                wire_message,
            ),
            Self::TooManyConnections(wire_message) => (
                Error::query_execution(wire_message.clone()),
                crate::network::protocol::sqlstate::TOO_MANY_CONNECTIONS,
                wire_message,
            ),
            Self::InvalidAuthorization(wire_message) => (
                Error::authentication(wire_message.clone()),
                crate::network::protocol::sqlstate::INVALID_AUTHORIZATION_SPECIFICATION,
                wire_message,
            ),
            Self::InsufficientPrivilege(wire_message) => (
                Error::query_execution(wire_message.clone()),
                crate::network::protocol::sqlstate::INSUFFICIENT_PRIVILEGE,
                wire_message,
            ),
            Self::ConfigurationLimitExceeded(wire_message) => (
                Error::query_execution(wire_message.clone()),
                crate::network::protocol::sqlstate::CONFIGURATION_LIMIT_EXCEEDED,
                wire_message,
            ),
            Self::InvalidParameterValue(wire_message) => (
                Error::query_execution(wire_message.clone()),
                crate::network::protocol::sqlstate::INVALID_PARAMETER_VALUE,
                wire_message,
            ),
            Self::AuditRefused(wire_message) => (
                Error::query_execution(wire_message.clone()),
                crate::network::protocol::sqlstate::IO_ERROR,
                wire_message,
            ),
        }
    }
}

impl From<Error> for StartupError {
    fn from(error: Error) -> Self {
        let text = error.to_string();
        if text.contains(crate::session::role_limits::CONFIGURATION_LIMIT_EXCEEDED_MARKER) {
            let clean = text
                .strip_prefix("Query execution error: ")
                .unwrap_or(&text)
                .strip_prefix("configuration_limit_exceeded: ")
                .unwrap_or(&text)
                .to_string();
            return Self::ConfigurationLimitExceeded(clean);
        }
        Self::Protocol(error)
    }
}

type StartupResult<T> = std::result::Result<T, StartupError>;

// The admin socket's login and the gate of the server-control statements.
mod admin_gate;
#[cfg(feature = "ha-tier1")]
pub(super) mod ha_online;
#[cfg(unix)]
pub use admin_gate::handle_connection_admin;

/// Internal non-blocking read/direct-write capability abstracted behind [`WireStreamIo`].
trait DirectSocketOps: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin {
    fn try_read_direct(&mut self, dst: &mut BytesMut) -> std::io::Result<Option<usize>>;
    async fn direct_read_buf(&mut self, dst: &mut BytesMut) -> std::io::Result<usize>;
    fn try_write_direct(&mut self, frame: &[u8]) -> std::io::Result<Option<usize>>;
    #[inline]
    fn raw_tcp_fd(&self) -> Option<i32> {
        None
    }
}

#[inline]
fn map_try_read_result(res: std::io::Result<usize>) -> std::io::Result<Option<usize>> {
    match res {
        Ok(n) => Ok(Some(n)),
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::Interrupted => Ok(None),
        Err(e) => Err(e),
    }
}

#[inline]
fn map_try_write_result(res: std::io::Result<usize>) -> std::io::Result<Option<usize>> {
    match res {
        Ok(n) => Ok(Some(n)),
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::Interrupted => Ok(None),
        Err(e) => Err(e),
    }
}

impl DirectSocketOps for TcpStream {
    #[inline]
    fn try_read_direct(&mut self, dst: &mut BytesMut) -> std::io::Result<Option<usize>> {
        map_try_read_result(self.try_read_buf(dst))
    }

    #[inline]
    async fn direct_read_buf(&mut self, dst: &mut BytesMut) -> std::io::Result<usize> {
        loop {
            match self.try_read_buf(dst) {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    self.readable().await?;
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    }

    #[inline]
    fn try_write_direct(&mut self, frame: &[u8]) -> std::io::Result<Option<usize>> {
        map_try_write_result(self.try_write(frame))
    }

    #[cfg(unix)]
    #[inline]
    fn raw_tcp_fd(&self) -> Option<i32> {
        Some(std::os::fd::AsRawFd::as_raw_fd(self))
    }
}

#[cfg(unix)]
impl DirectSocketOps for UnixStream {
    #[inline]
    fn try_read_direct(&mut self, dst: &mut BytesMut) -> std::io::Result<Option<usize>> {
        map_try_read_result(self.try_read_buf(dst))
    }

    #[inline]
    async fn direct_read_buf(&mut self, dst: &mut BytesMut) -> std::io::Result<usize> {
        loop {
            match self.try_read_buf(dst) {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    self.readable().await?;
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    }

    #[inline]
    fn try_write_direct(&mut self, frame: &[u8]) -> std::io::Result<Option<usize>> {
        map_try_write_result(self.try_write(frame))
    }
}

impl DirectSocketOps for SecureConnection<TcpStream> {
    #[inline]
    fn try_read_direct(&mut self, dst: &mut BytesMut) -> std::io::Result<Option<usize>> {
        match self {
            Self::Plain(tcp) => tcp.try_read_direct(dst),
            Self::Tls(_) => Ok(None),
        }
    }

    #[inline]
    async fn direct_read_buf(&mut self, dst: &mut BytesMut) -> std::io::Result<usize> {
        match self {
            Self::Plain(tcp) => tcp.direct_read_buf(dst).await,
            Self::Tls(_) => tokio::io::AsyncReadExt::read_buf(self, dst).await,
        }
    }

    #[inline]
    fn try_write_direct(&mut self, frame: &[u8]) -> std::io::Result<Option<usize>> {
        match self {
            Self::Plain(tcp) => tcp.try_write_direct(frame),
            Self::Tls(_) => Ok(None),
        }
    }

    #[cfg(unix)]
    #[inline]
    fn raw_tcp_fd(&self) -> Option<i32> {
        match self {
            Self::Plain(tcp) => Some(std::os::fd::AsRawFd::as_raw_fd(tcp)),
            Self::Tls(tls) => Some(std::os::fd::AsRawFd::as_raw_fd(tls.get_ref().0)),
        }
    }
}

impl DirectSocketOps for tokio::io::DuplexStream {
    #[inline]
    fn try_read_direct(&mut self, _dst: &mut BytesMut) -> std::io::Result<Option<usize>> {
        Ok(None)
    }

    #[inline]
    async fn direct_read_buf(&mut self, dst: &mut BytesMut) -> std::io::Result<usize> {
        tokio::io::AsyncReadExt::read_buf(self, dst).await
    }

    #[inline]
    fn try_write_direct(&mut self, _frame: &[u8]) -> std::io::Result<Option<usize>> {
        Ok(None)
    }
}

async fn write_direct_or_async<D: DirectSocketOps>(sock: &mut D, frame: &[u8]) -> std::io::Result<()> {
    if frame.is_empty() {
        return Ok(());
    }
    let written = match sock.try_write_direct(frame)? {
        Some(n) if n >= frame.len() => return Ok(()),
        Some(n) => n,
        None => 0,
    };
    if let Some(rem) = frame.get(written..) {
        AsyncWriteExt::write_all(sock, rem).await?;
    }
    AsyncWriteExt::flush(sock).await
}

/// Opportunistic non-blocking read + unbuffered single-frame response write on wire streams.
#[doc(hidden)]
#[allow(async_fn_in_trait)]
pub trait WireStreamIo: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin {
    fn try_read_nonblocking(&mut self, dst: &mut BytesMut) -> std::io::Result<Option<usize>>;

    async fn read_into_buf(&mut self, dst: &mut BytesMut) -> std::io::Result<usize>;

    async fn write_frame_and_flush(&mut self, frame: &[u8]) -> std::io::Result<()>;

    #[inline]
    fn raw_tcp_fd(&self) -> Option<i32> {
        None
    }
}

macro_rules! impl_wire_stream_io_direct {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl WireStreamIo for $ty {
                #[inline]
                fn try_read_nonblocking(&mut self, dst: &mut BytesMut) -> std::io::Result<Option<usize>> {
                    self.try_read_direct(dst)
                }

                #[inline]
                async fn read_into_buf(&mut self, dst: &mut BytesMut) -> std::io::Result<usize> {
                    self.direct_read_buf(dst).await
                }

                #[inline]
                async fn write_frame_and_flush(&mut self, frame: &[u8]) -> std::io::Result<()> {
                    write_direct_or_async(self, frame).await
                }

                #[inline]
                fn raw_tcp_fd(&self) -> Option<i32> {
                    DirectSocketOps::raw_tcp_fd(self)
                }
            }

            impl WireStreamIo for BufWriter<$ty> {
                #[inline]
                fn try_read_nonblocking(&mut self, dst: &mut BytesMut) -> std::io::Result<Option<usize>> {
                    self.get_mut().try_read_direct(dst)
                }

                #[inline]
                async fn read_into_buf(&mut self, dst: &mut BytesMut) -> std::io::Result<usize> {
                    self.get_mut().direct_read_buf(dst).await
                }

                #[inline]
                async fn write_frame_and_flush(&mut self, frame: &[u8]) -> std::io::Result<()> {
                    if !self.buffer().is_empty() {
                        AsyncWriteExt::write_all(self, frame).await?;
                        return AsyncWriteExt::flush(self).await;
                    }
                    write_direct_or_async(self.get_mut(), frame).await
                }

                #[inline]
                fn raw_tcp_fd(&self) -> Option<i32> {
                    DirectSocketOps::raw_tcp_fd(self.get_ref())
                }
            }
        )+
    };
}

impl_wire_stream_io_direct!(TcpStream, SecureConnection<TcpStream>, tokio::io::DuplexStream);
#[cfg(unix)]
impl_wire_stream_io_direct!(UnixStream);

/// PostgreSQL connection handler
///
/// Uses `BufWriter` to batch all write_all() calls into a single TCP packet,
/// flushed once at the end of each response cycle (ReadyForQuery). Combined
/// with TCP_NODELAY on the socket, this minimizes both syscalls and latency.
pub struct PgConnectionHandler<S = BufWriter<TcpStream>> {
    pub(super) stream: S,
    pub(super) database: Arc<EmbeddedDatabase>,
    pub(super) session_handles: Option<crate::WireSessionHandles>,
    auth_manager: Arc<AuthManager>,
    pub(super) catalog: PgCatalog,
    pub(super) prepared_statements: PreparedStatementManager,
    pub(super) local_wire_cache: super::result_cache::LocalWireCache,
    pub(super) authenticated: bool,
    pub(super) transaction_status: TransactionStatus,
    buffer: BytesMut,
    username: Option<String>,
    scram_state: Option<ScramAuthState>,
    pub(super) write_buf: BytesMut,
    /// When `true`, `send_ready_for_query()` is a no-op. Used by
    /// multi-statement simple query dispatch to emit a single trailing
    /// ReadyForQuery after the whole `;`-separated batch.
    pub(super) suppress_ready_for_query: bool,
    /// HDB-004: set by [`Self::send_error_message`] — the ONE place an
    /// `ErrorResponse` is built — whenever this connection puts an error on the
    /// wire, at any severity. A statement that answers its own error inline
    /// (`send_error(…)` then `return Ok(())`) is indistinguishable from a
    /// successful one to the multi-statement simple-query loop without it, and
    /// the loop would keep executing the rest of the message; PostgreSQL
    /// abandons every remaining statement after the first error. Cleared at the
    /// start of each batch.
    pub(super) statement_error_reported: bool,
    /// The SQLSTATE of the last `ErrorResponse` this connection sent: the
    /// outcome the audit log records for a statement that answered its own
    /// error (`crate::audit::sink`).
    last_error_code: String,
    /// HDB-004: true while the session transaction that the multi-statement
    /// simple-query loop opened for the batch — PostgreSQL's *implicit
    /// transaction block* — is live. The wire-visible `transaction_status`
    /// deliberately stays `Idle` for it: PostgreSQL also reports `I` in
    /// ReadyForQuery throughout an implicit block.
    pub(super) implicit_transaction: bool,
    /// Extended-query protocol requires ErrorResponse, then discarding input
    /// until Sync, then ReadyForQuery. Sending ReadyForQuery early can make
    /// drivers close or wedge the connection after an Execute-time error.
    pub(super) awaiting_sync_after_error: bool,
    /// GH#40: this connection's LISTEN mailbox (`crate::notify`), drained
    /// before each ReadyForQuery outside a transaction block and while idle.
    pub(super) notify_mailbox: Option<Arc<crate::notify::Mailbox>>,
    /// Last reported `(role_code, authority_epoch, writable, shard_map_version)` for async
    /// `ParameterStatus` updates before `ReadyForQuery` (`None` until startup completes).
    last_reported_shard_status: Option<(u8, u64, bool, u64)>,
    /// Per-connection database session (R0.1). Transactions opened by this
    /// connection live in the session, not in the process-global slot, so
    /// concurrent connections get isolated transactions.
    pub(super) session_id: crate::session::SessionId,
    /// GH#28: the listener's connection-lifetime policy (authentication /
    /// idle deadlines, the `max_connections` it enforces). Seeded disabled by
    /// every constructor; the server overrides it via
    /// [`Self::with_connection_policy`] before `handle()`.
    pub(super) policy: ConnectionPolicy,
    /// GH#28: set once this connection has `SET` / `RESET` one of the idle
    /// GUCs, so the default hot path (no override, `idle_* = 0`) never takes
    /// the session lock to compute a deadline.
    idle_guc_overridden: bool,
    /// Negotiated TLS key-exchange group (e.g. `"X25519MLKEM768"` for the PQ
    /// hybrid group, `"X25519"` for classical), captured once at TLS accept
    /// time by [`super::server::PgServer::negotiate`]. `None` on a plaintext
    /// connection, or when this handler was constructed without going
    /// through the listener's TLS negotiation (embedders, tests).
    tls_kx_group: Option<String>,
    /// Spec P5.1 §3.2 step 5: this connection was opened after this
    /// process's primary was fenced (`standby_posture::is_fenced` when it
    /// was constructed). One opened before the fence is ended with FATAL
    /// 57P01 at its next statement; one opened after is served reads only.
    #[cfg_attr(not(feature = "ha-tier1"), allow(dead_code))]
    admitted_after_fence: bool,
    /// Spec P5.2 §1: this connection's registration in the process's
    /// session registry (`super::sessions`), through which a fence or a
    /// promotion PUSHES its termination. `None` for a handler no listener
    /// accepted (embedders, tests): only the lazy, next-statement path ends it.
    /// Declared AFTER `database` and `catalog`, so it drops after them: when
    /// the registry sees this session gone, the database it held is released
    /// (spec P5.2 §8.A — a promotion waits for exactly that).
    session_ticket: Option<super::sessions::SessionTicket>,
    /// Spec R5.1: a cancel request arrived for this connection (`None` until the client
    /// has been told its key). Cleared with each message read: a cancel that finds no
    /// statement running does nothing.
    cancel_requested: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    /// Spec P5.2 §1-§2: the FATAL 57P01 this session owes — a pushed
    /// termination, or its own close after answering `pg_promote` — sent once
    /// its current message cycle is over (at the next ReadyForQuery), or at
    /// the deadline if the cycle does not end by then.
    pub(super) terminating: Option<PendingTermination>,
    /// The listener this connection arrived on and how it logged in
    /// (`crate::admin`): what decides whether it may administer the server.
    admin: crate::admin::SessionOrigin,
    /// Client socket address captured at accept time (`None` on Unix/embedded streams).
    peer_addr: Option<std::net::SocketAddr>,
    /// Resolved database name for this connection (`pg_stat_activity.datname` / audit log).
    database_name: String,
}

/// Spec P5.2 §1: a termination this session sends once its message cycle is
/// over (module `super::sessions`).
#[derive(Debug, Clone)]
pub(super) struct PendingTermination {
    message: String,
    /// Past it the FATAL goes out even mid-cycle: a pipelining client that
    /// stops before its `Sync` does not keep the session (and the store it
    /// holds) alive. `[server] close_timeout` from the moment it was owed.
    deadline: tokio::time::Instant,
}

/// GH#28: what the listener decided for this connection at accept time.
#[derive(Debug, Clone)]
pub(super) struct ConnectionPolicy {
    /// Timeouts / keepalive / warning policy of the listener.
    pub(super) timeouts: ConnectionTimeouts,
    /// The connection limit the listener enforces (what `SHOW max_connections`
    /// answers) — `PgServerConfig::max_connections`, never a literal.
    pub(super) max_connections: usize,
    /// ONE absolute deadline for the whole handshake, computed when the
    /// socket was accepted, so the server-side pre-startup reads, the TLS
    /// accept, the startup packet and every password / SCRAM round trip
    /// share a single `authentication_timeout` budget. `None` = compute from
    /// `timeouts` when `handle()` starts (Unix-socket / embedder path).
    pub(super) auth_deadline: Option<tokio::time::Instant>,
}

impl ConnectionPolicy {
    /// Disabled timeouts, no deadline; `max_connections` from the database's
    /// `[server]` config so `SHOW max_connections` is never a literal.
    pub(super) fn embedded_default(database: &EmbeddedDatabase) -> Self {
        Self {
            timeouts: ConnectionTimeouts::disabled(),
            max_connections: database.storage.config().server.max_connections,
            auth_deadline: None,
        }
    }

    /// The policy for a socket accepted NOW: the authentication deadline is
    /// one absolute instant from this moment.
    pub(super) fn at_accept(timeouts: ConnectionTimeouts, max_connections: usize) -> Self {
        let auth_deadline = timeouts
            .read_deadline(SessionActivity::Authenticating)
            .map(|d| tokio::time::Instant::now() + d);
        Self {
            timeouts,
            max_connections,
            auth_deadline,
        }
    }
}

/// Spec P5.2 §1: the next termination the registry publishes, `None` once
/// its watch is closed; never completes without a watch.
async fn next_termination(
    watch: &mut Option<tokio::sync::watch::Receiver<super::sessions::Terminate>>,
) -> Option<super::sessions::Terminate> {
    match watch {
        Some(watch) => match watch.changed().await {
            Ok(()) => Some(watch.borrow_and_update().clone()),
            Err(_) => None,
        },
        None => std::future::pending().await,
    }
}

/// Until a termination owed mid-cycle must go out anyway; never without one.
/// GH#40: resolves when a notification reaches `mailbox`; never without one.
async fn wait_for_notification(mailbox: Option<&crate::notify::Mailbox>) {
    match mailbox {
        Some(mailbox) => mailbox.wait().await,
        None => std::future::pending().await,
    }
}

/// Resolves when `pg_terminate_backend` or `KILL CONNECTION` signals this session's
/// `SessionScopedState::subscribe_terminate()` watch channel.
async fn next_backend_terminate(watch: &mut Option<tokio::sync::watch::Receiver<bool>>) -> bool {
    match watch {
        Some(rx) => {
            if rx.has_changed().unwrap_or(false) && *rx.borrow_and_update() {
                return true;
            }
            match rx.changed().await {
                Ok(()) => *rx.borrow_and_update(),
                Err(_) => {
                    *watch = None;
                    std::future::pending().await
                }
            }
        }
        None => std::future::pending().await,
    }
}

async fn sleep_until_owed(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Pre-decoded state for a fused `[Close('S')] + Parse + Describe('S') + Sync` pipeline.
pub(super) struct FusedParseDescSyncData {
    pub(super) close_stmt: Option<String>,
    pub(super) statement_name: String,
    pub(super) query: String,
    pub(super) param_types: Vec<i32>,
}

/// Pre-decoded state for a zero-alloc fused `Bind("", stmt, ...) + Execute("", 0) + Sync` pipeline.
pub(super) struct FusedBindExecSyncData {
    pub(super) statement: Arc<super::prepared::PreparedStatement>,
    pub(super) default_text_wire_plan: Option<Arc<super::prepared::WirePlan>>,
    pub(super) default_binary_wire_plan: Option<Arc<super::prepared::WirePlan>>,
    pub(super) exec_meta: super::prepared::PreparedExecMeta,
    pub(super) decode_error: Option<Error>,
    pub(super) include_portal_describe: bool,
}

/// GH#28: result of one deadlined wait for the next frontend message.
pub(super) enum ReadOutcome {
    /// A complete message arrived.
    Message(FrontendMessage),
    /// A complete `[Close('S')] + Parse + Describe('S') + Sync` pipeline arrived.
    FusedParseDescSync(FusedParseDescSyncData),
    /// A complete `Bind("", stmt, ...) + Execute("", 0) + Sync` pipeline arrived.
    FusedBindExecSync(FusedBindExecSyncData),
    /// A complete standalone simple-query `BEGIN` (`true`) or `COMMIT` (`false`).
    FastSimpleTxn(bool),
    /// A complete `[Close('S')] +` simple-query session GUC (`SET` or `RESET`).
    FastSimpleGuc {
        close_stmt: Option<String>,
        is_set: bool,
        sql: String,
    },
    /// A complete `[Close('S')] +` simple-query plain session GUC already applied inline.
    FastSimpleGucApplied {
        close_stmt: Option<String>,
        tag: &'static str,
    },
    /// A complete `Close('S', stmt) + Sync` pipeline.
    FastCloseSync(String),
    /// The peer closed the connection.
    Eof,
    /// An idle deadline expired before ANY byte of the next message arrived.
    /// Carries the TIMER that fired (candidate 2: `Idle` =
    /// `idle_session_timeout`, `IdleInTransaction` =
    /// `idle_in_transaction_session_timeout` — see
    /// `ConnectionTimeouts::armed_timer`), not merely the state the session
    /// was in, so the FATAL names the budget that actually ran out. The
    /// connection must be closed — there is no continue path (the read
    /// future was dropped).
    Expired(SessionActivity),
}

impl<S> Drop for PgConnectionHandler<S> {
    fn drop(&mut self) {
        // Roll back any open transaction and release the session when the
        // connection ends, however it ends.
        let _ = self.database.destroy_session(self.session_id);
    }
}

impl PgConnectionHandler<BufWriter<TcpStream>> {
    /// Create a new connection handler with TcpStream (wrapped in BufWriter)
    pub fn new(
        stream: TcpStream,
        database: Arc<EmbeddedDatabase>,
        auth_manager: Arc<AuthManager>,
        initial_data: Option<&[u8]>,
    ) -> Self {
        let mut buffer = BytesMut::with_capacity(8192);
        if let Some(data) = initial_data {
            buffer.extend_from_slice(data);
        }

        let peer_addr = stream.peer_addr().ok();
        let session_id = database
            .create_network_session("pg_wire")
            .expect("wire session creation is infallible");
        if let Some(addr) = peer_addr {
            let ip = addr.ip().to_string();
            let _ = database.set_session_client_address(session_id, Some(&ip), i32::from(addr.port()));
        }
        let session_handles = database.session_handles(session_id);
        let policy = ConnectionPolicy::embedded_default(&database);
        Self {
            admin: crate::admin::SessionOrigin::tcp(false),
            peer_addr,
            database_name: "heliosdb".to_string(),
            stream: BufWriter::with_capacity(32 * 1024, stream),
            database: database.clone(),
            session_handles,
            auth_manager,
            catalog: PgCatalog::with_database(database),
            prepared_statements: PreparedStatementManager::new(),
            local_wire_cache: super::result_cache::LocalWireCache::new(),
            authenticated: false,
            transaction_status: TransactionStatus::Idle,
            buffer,
            username: None,
            scram_state: None,
            write_buf: BytesMut::with_capacity(16 * 1024),
            suppress_ready_for_query: false,
            statement_error_reported: false,
            last_error_code: String::new(),
            implicit_transaction: false,
            awaiting_sync_after_error: false,
            notify_mailbox: None,
            last_reported_shard_status: None,
            session_id,
            policy,
            idle_guc_overridden: false,
            tls_kx_group: None,
            admitted_after_fence: crate::standby_posture::is_fenced(),
            session_ticket: None,
            cancel_requested: None,
            terminating: None,
        }
    }
}

#[cfg(unix)]
impl PgConnectionHandler<BufWriter<UnixStream>> {
    /// Create a new connection handler bound to a Unix domain socket stream.
    pub fn new_unix(stream: UnixStream, database: Arc<EmbeddedDatabase>, auth_manager: Arc<AuthManager>) -> Self {
        let session_id = database
            .create_network_session("pg_wire")
            .expect("wire session creation is infallible");
        let _ = database.set_session_client_address(session_id, None, -1);
        let session_handles = database.session_handles(session_id);
        let policy = ConnectionPolicy::embedded_default(&database);
        Self {
            admin: crate::admin::SessionOrigin::new(crate::admin::Listener::Unix),
            peer_addr: None,
            database_name: "heliosdb".to_string(),
            stream: BufWriter::with_capacity(32 * 1024, stream),
            database: database.clone(),
            session_handles,
            auth_manager,
            catalog: PgCatalog::with_database(database),
            prepared_statements: PreparedStatementManager::new(),
            local_wire_cache: super::result_cache::LocalWireCache::new(),
            authenticated: false,
            transaction_status: TransactionStatus::Idle,
            buffer: BytesMut::with_capacity(8192),
            username: None,
            scram_state: None,
            write_buf: BytesMut::with_capacity(16 * 1024),
            suppress_ready_for_query: false,
            statement_error_reported: false,
            last_error_code: String::new(),
            implicit_transaction: false,
            awaiting_sync_after_error: false,
            notify_mailbox: None,
            last_reported_shard_status: None,
            session_id,
            policy,
            idle_guc_overridden: false,
            tls_kx_group: None,
            admitted_after_fence: crate::standby_posture::is_fenced(),
            session_ticket: None,
            cancel_requested: None,
            terminating: None,
        }
    }
}

/// Accept a PostgreSQL client connection over a Unix domain socket using an
/// explicit [`AuthManager`].
///
/// The daemon passes the SAME `Arc<AuthManager>` the TCP listener serves, so a
/// `--pg-socket-dir` socket cannot be used to bypass the wire credential: a
/// configured method authenticates exactly as it does over TCP, and an absent
/// credential fails closed. Embedded callers that genuinely want the old
/// "kernel file-permission trust" behaviour pass a trust manager explicitly.
#[cfg(unix)]
pub async fn handle_connection_unix(
    database: Arc<EmbeddedDatabase>,
    stream: UnixStream,
    auth_manager: Arc<AuthManager>,
    _connection_id: u32,
) -> Result<()> {
    let mut handler = PgConnectionHandler::new_unix(stream, database, auth_manager);
    handler.handle().await
}

/// GH#28: [`handle_connection_unix`] with the listener's connection-lifetime
/// policy (`authentication_timeout`, idle timeouts). `max_connections` for
/// `SHOW` comes from the database's `[server]` config.
#[cfg(unix)]
pub async fn handle_connection_unix_with_timeouts(
    database: Arc<EmbeddedDatabase>,
    stream: UnixStream,
    auth_manager: Arc<AuthManager>,
    _connection_id: u32,
    timeouts: ConnectionTimeouts,
) -> Result<()> {
    let max_connections = database.storage.config().server.max_connections;
    let mut handler = PgConnectionHandler::new_unix(stream, database, auth_manager)
        .with_connection_policy(ConnectionPolicy::at_accept(timeouts, max_connections));
    handler.handle().await
}

/// Spec P5.2 §1: [`handle_connection_unix_with_timeouts`] for a connection
/// the listener registered (`super::sessions::SessionRegistry::admit`, made
/// before its database was chosen): a fence or a promotion pushes its
/// termination to it like to a TCP session.
#[cfg(unix)]
pub async fn handle_connection_unix_registered(
    database: Arc<EmbeddedDatabase>,
    stream: UnixStream,
    auth_manager: Arc<AuthManager>,
    timeouts: ConnectionTimeouts,
    ticket: super::sessions::SessionTicket,
) -> Result<()> {
    let max_connections = database.storage.config().server.max_connections;
    let mut handler = PgConnectionHandler::new_unix(stream, database, auth_manager)
        .with_connection_policy(ConnectionPolicy::at_accept(timeouts, max_connections));
    handler.attach_session_ticket(ticket);
    handler.handle().await
}

impl PgConnectionHandler<BufWriter<SecureConnection<TcpStream>>> {
    /// Create a new connection handler with SecureConnection (wrapped in BufWriter)
    pub fn new_with_stream(
        stream: SecureConnection<TcpStream>,
        database: Arc<EmbeddedDatabase>,
        auth_manager: Arc<AuthManager>,
        initial_data: Option<&[u8]>,
    ) -> Self {
        let mut buffer = BytesMut::with_capacity(8192);
        if let Some(data) = initial_data {
            buffer.extend_from_slice(data);
        }

        let session_id = database
            .create_network_session("pg_wire")
            .expect("wire session creation is infallible");
        let session_handles = database.session_handles(session_id);
        let policy = ConnectionPolicy::embedded_default(&database);
        Self {
            admin: crate::admin::SessionOrigin::tcp(matches!(stream, SecureConnection::Tls(_))),
            peer_addr: None,
            database_name: "heliosdb".to_string(),
            stream: BufWriter::with_capacity(32 * 1024, stream),
            database: database.clone(),
            session_handles,
            auth_manager,
            catalog: PgCatalog::with_database(database),
            prepared_statements: PreparedStatementManager::new(),
            local_wire_cache: super::result_cache::LocalWireCache::new(),
            authenticated: false,
            transaction_status: TransactionStatus::Idle,
            buffer,
            username: None,
            scram_state: None,
            write_buf: BytesMut::with_capacity(16 * 1024),
            suppress_ready_for_query: false,
            statement_error_reported: false,
            last_error_code: String::new(),
            implicit_transaction: false,
            awaiting_sync_after_error: false,
            notify_mailbox: None,
            last_reported_shard_status: None,
            session_id,
            policy,
            idle_guc_overridden: false,
            tls_kx_group: None,
            admitted_after_fence: crate::standby_posture::is_fenced(),
            session_ticket: None,
            cancel_requested: None,
            terminating: None,
        }
    }
}

impl<S> PgConnectionHandler<S>
where
    S: WireStreamIo,
{
    /// Test-only constructor over an arbitrary stream, pre-authenticated.
    /// Used by the in-crate wire tests (`wire_tests.rs`) — fields are
    /// private, so tests outside this module need a builder.
    #[cfg(test)]
    pub(super) fn new_for_tests(database: Arc<EmbeddedDatabase>, stream: S) -> Self {
        let session_id = database
            .create_wire_session("pg_wire_test")
            .expect("wire session creation is infallible");
        let session_handles = database.session_handles(session_id);
        let mut handler = Self {
            admin: crate::admin::SessionOrigin::tcp(false),
            peer_addr: None,
            database_name: "heliosdb".to_string(),
            stream,
            policy: ConnectionPolicy::embedded_default(&database),
            idle_guc_overridden: false,
            tls_kx_group: None,
            admitted_after_fence: crate::standby_posture::is_fenced(),
            session_ticket: None,
            cancel_requested: None,
            terminating: None,
            session_id,
            database: Arc::clone(&database),
            session_handles,
            auth_manager: Arc::new(AuthManager::new(AuthMethod::Trust)),
            catalog: PgCatalog::with_database(database),
            prepared_statements: PreparedStatementManager::new(),
            local_wire_cache: super::result_cache::LocalWireCache::new(),
            authenticated: true,
            transaction_status: TransactionStatus::Idle,
            buffer: BytesMut::with_capacity(8192),
            username: None,
            scram_state: None,
            write_buf: BytesMut::with_capacity(4096),
            suppress_ready_for_query: false,
            statement_error_reported: false,
            last_error_code: String::new(),
            implicit_transaction: false,
            awaiting_sync_after_error: false,
            notify_mailbox: None,
            last_reported_shard_status: None,
        };
        handler.attach_notify_mailbox();
        handler
    }

    /// sprinter 1703dba8e82d: publish THIS connection's session-private table
    /// namespace for the duration of one piece of work that runs AHEAD of the
    /// engine.
    ///
    /// The catalog interceptors (`PgCatalog::handle_query`, and the
    /// extended-protocol Parse/Execute fast paths) answer `pg_class` /
    /// `pg_tables` / `pg_attribute` / `\dt` straight from
    /// `Catalog::list_tables()` without ever entering an `EmbeddedDatabase`
    /// `_for_session` funnel — so the per-statement scoped-state thread-local
    /// those funnels install is not there. That is the standing trap in this
    /// codebase: a protocol-layer caller must resolve session state from the
    /// `SessionId` it holds, never from a thread-local the engine has not had
    /// the chance to install. This does exactly that.
    ///
    /// Returns `None` — no session lookup, no thread-local traffic — until some
    /// connection to this database actually creates a temp table, so the
    /// default path is byte-identical to before. The guard is `!Send` on
    /// purpose; keep it inside the SYNCHRONOUS call it wraps.
    ///
    /// sprinter 6bc4a4040eb7 (phase B3): the same trap for the BRANCH
    /// catalog — a session on a branch must see its branch's tables and
    /// columns in `information_schema` / `pg_catalog` / `\d`, so the guard
    /// also publishes the session's backend state (its branch binding) when it
    /// is on one (`EmbeddedDatabase::session_catalog_probe_scope`; one session
    /// lookup).
    pub(super) fn temp_namespace_guard(&self) -> crate::ProtocolCatalogGuard {
        let temp = if self.database.storage.temp_tables_present() {
            self.database
                .session_backend_pid(self.session_id)
                .ok()
                .map(crate::sql::temp_tables::TempNamespaceGuard::install)
        } else {
            None
        };
        crate::ProtocolCatalogGuard::new(temp, self.database.session_catalog_probe_scope(self.session_id))
    }

    /// GH#28: install the listener's connection-lifetime policy. Keeps every
    /// constructor's arity unchanged (embedders call `new_with_stream`).
    pub(super) fn with_connection_policy(mut self, policy: ConnectionPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Record the TLS key-exchange group negotiated by
    /// [`super::server::PgServer::negotiate`] (`None` on a plaintext
    /// connection). Queryable via `SHOW ssl_key_exchange`.
    pub(super) fn with_tls_kx_group(mut self, group: Option<String>) -> Self {
        self.tls_kx_group = group;
        self
    }

    /// Record the peer socket address captured at `accept` time and publish it
    /// to `pg_stat_activity` / `hdb_sessions` and the audit log.
    pub(super) fn with_peer_address(mut self, addr: Option<std::net::SocketAddr>) -> Self {
        self.peer_addr = addr;
        if let Some(a) = addr {
            let ip = a.ip().to_string();
            let _ = self
                .database
                .set_session_client_address(self.session_id, Some(&ip), i32::from(a.port()));
        }
        self
    }

    /// Spec P5.2 §1: the registration the listener made when it accepted
    /// this connection (`super::sessions::SessionRegistry::admit`), through
    /// which a fence or a promotion pushes its termination. Released with the
    /// handler.
    pub(super) fn attach_session_ticket(&mut self, ticket: super::sessions::SessionTicket) {
        self.session_ticket = Some(ticket);
    }

    /// Spec P5.2 §1: the termination `terminate` ends this session with,
    /// noted once — sent when the current message cycle is over (or at the
    /// `close_timeout` deadline).
    fn note_termination(&mut self, terminate: &super::sessions::Terminate) {
        if self.terminating.is_some() {
            return;
        }
        let targeted = self
            .session_ticket
            .as_ref()
            .is_some_and(|ticket| ticket.targeted_by(terminate, self.admitted_after_fence));
        if targeted {
            self.owe_termination(terminate.message.clone());
        }
    }

    /// This session ends with FATAL 57P01 `message` once its message cycle
    /// is over (spec P5.2 §1-§2).
    pub(super) fn owe_termination(&mut self, message: String) {
        if self.terminating.is_none() {
            self.terminating = Some(PendingTermination {
                message,
                deadline: tokio::time::Instant::now() + self.teardown_write_budget(),
            });
        }
    }

    /// Send the owed FATAL 57P01 (bounded by `close_timeout`, to a peer that
    /// may have stopped reading). The caller then closes the connection.
    async fn send_owed_termination(&mut self) {
        let Some(pending) = self.terminating.clone() else {
            return;
        };
        tracing::info!(session_id = ?self.session_id, "{}", pending.message);
        let budget = self.teardown_write_budget();
        let _ = tokio::time::timeout(budget, async {
            let _ = self
                .send_error_message(
                    "FATAL",
                    crate::network::protocol::sqlstate::ADMIN_SHUTDOWN,
                    &pending.message,
                    None,
                    None,
                )
                .await;
            let _ = self.flush().await;
        })
        .await;
    }

    /// Handle connection lifecycle
    ///
    /// GH#28: the startup / authentication phase runs under ONE absolute
    /// `authentication_timeout` deadline (the instant the server computed at
    /// accept, or — for Unix-socket / embedder handlers — now + the policy's
    /// budget). Expiry writes NOTHING to the unauthenticated peer (fail
    /// closed; PostgreSQL `_exit(1)`s) and returns `Ok`, so the caller drops
    /// the handler → `Drop` → `destroy_session` → the listener's permit.
    pub async fn handle(&mut self) -> Result<()> {
        self.handle_with_shard_ticket(None).await
    }

    pub(super) async fn handle_with_shard_ticket(
        &mut self,
        shard_ticket: Option<super::server::ShardAffinityTicket>,
    ) -> Result<()> {
        tracing::info!("New PostgreSQL connection");

        let auth_deadline = self.policy.auth_deadline.or_else(|| {
            self.policy
                .timeouts
                .read_deadline(SessionActivity::Authenticating)
                .map(|d| tokio::time::Instant::now() + d)
        });
        match auth_deadline {
            Some(at) => match tokio::time::timeout_at(at, self.startup()).await {
                Ok(result) => result?,
                Err(_elapsed) => {
                    // DEBUG, not higher: internet scanners produce this at volume.
                    tracing::debug!("authentication_timeout expired during startup; closing connection");
                    return Ok(());
                }
            },
            None => self.startup().await?,
        }

        let result = self.run_message_loop(shard_ticket).await;
        let outcome = match &result {
            Ok(()) => "ok",
            Err(e) => sqlstate_for_error(e),
        };
        if let Err(e) = crate::audit::sink::record_connection(&self.audit_context(), "disconnect", "", outcome) {
            tracing::error!("audit log: disconnect not recorded: {e}");
        }
        result
    }

    /// Who this connection's audit records are about.
    pub(super) fn audit_context(&self) -> crate::audit::sink::Context {
        let session = self
            .database
            .session_backend_pid(self.session_id)
            .ok()
            .and_then(|pid| u64::try_from(pid).ok())
            .unwrap_or(self.session_id.0);
        let branch = self
            .database
            .session_manager
            .get_session(self.session_id)
            .ok()
            .map_or_else(|| "main".to_string(), |s| s.read().scoped.branch_name());
        let client = self
            .peer_addr
            .map_or_else(|| self.admin.listener.as_str().to_string(), |a| a.to_string());
        crate::audit::sink::Context {
            session,
            role: self.username.clone().unwrap_or_default(),
            client,
            database: self.database_name.clone(),
            branch,
        }
    }

    /// Startup and authentication (the pre-`ReadyForQuery` half of the
    /// connection). Bounded by the caller's `authentication_timeout`.
    async fn startup(&mut self) -> Result<()> {
        if let Err(startup_error) = self.handle_startup().await {
            let (e, code, wire_message) = startup_error.into_wire_error();
            if code == crate::network::protocol::sqlstate::INVALID_PASSWORD
                // sprinter c5afe5e41eac: an unknown database name is now a
                // post-authentication client mistake (a typo'd `dbname`, a
                // dropped tenant), not a server failure — and its message
                // carries a client-chosen string just like a credential
                // rejection does. Same treatment.
                || code == crate::network::protocol::sqlstate::INVALID_CATALOG_NAME
            {
                // A credential rejection carries the client-chosen user name;
                // keep it out of the ERROR log (scanners produce these at
                // volume) and Debug-escape it so it cannot forge log lines.
                tracing::debug!(reason = ?wire_message, "Startup rejected");
            } else {
                tracing::error!("Startup failed: {}", e);
            }
            // ErrorResponse ONLY — no ReadyForQuery. A FATAL during startup
            // ends the connection; PostgreSQL never sends `Z` after it, and a
            // client that sees one may believe the session is usable.
            let _ = self.send_error_message("FATAL", code, &wire_message, None, None).await;
            let _ = self.flush().await;
            if let Err(audit) =
                crate::audit::sink::record_connection(&self.audit_context(), "login failed", &wire_message, code)
            {
                tracing::error!("audit log: failed login not recorded: {audit}");
            }
            return Err(e);
        }
        let detail = format!(
            "listener {}, authentication {}",
            self.admin.listener.as_str(),
            self.admin.auth.map_or("none", crate::admin::AuthKind::as_str)
        );
        if let Err(e) = crate::audit::sink::record_connection(&self.audit_context(), "connect", &detail, "ok") {
            tracing::error!("audit log: connection not recorded: {e}");
        }
        Ok(())
    }

    /// The main message loop. Each wait for the NEXT frontend message runs
    /// under the idle deadline for the session's current state
    /// (`idle_session_timeout` outside a transaction block,
    /// `idle_in_transaction_session_timeout` inside one); statement execution
    /// is never bounded. Expiry sends PostgreSQL's FATAL (57P05 / 25P03) under
    /// a bound and closes — the `Drop` impl rolls back and releases the slot.
    async fn run_message_loop(&mut self, mut shard_ticket: Option<super::server::ShardAffinityTicket>) -> Result<()> {
        use crate::network::protocol::sqlstate;

        tracing::debug!("Entering main message loop");
        // sprinter 263befdf85ca (a): is the session IDLE at a ReadyForQuery,
        // or part-way through a pipelined extended-query batch?
        //
        // PostgreSQL arms its idle timers in exactly one place — inside
        // `if (send_ready_for_query)` in `PostgresMain`, just before it emits
        // ReadyForQuery and blocks. A backend that has read a `Parse` and is
        // waiting for the rest of the batch is NOT idle, and no idle timer
        // runs. Nano armed one before every read, so a pipelining client that
        // sent `Parse` and paused longer than `idle_session_timeout` before its
        // `Bind`/`Sync` was disconnected mid-batch — a correct client killed
        // for a state PostgreSQL does not even measure.
        //
        // `startup()` ends with a ReadyForQuery, so the first wait is idle.
        let mut at_ready_for_query = true;
        // Spec P5.2 §1: the registry's terminations, watched while this
        // session waits for its next message (a termination published while
        // it was authenticating shows as changed at once). A session that is
        // part-way through a message cycle finishes it first.
        let mut terminations = self.session_ticket.as_ref().map(super::sessions::SessionTicket::watch);
        let mut backend_terminated = self
            .database
            .session_manager
            .get_session(self.session_id)
            .ok()
            .map(|s| s.read().scoped.subscribe_terminate());
        if let Some(ticket) = &self.session_ticket {
            ticket.established(self.database.session_backend_pid(self.session_id).ok());
        }
        if backend_terminated.as_mut().is_some_and(|rx| *rx.borrow_and_update()) {
            backend_terminated = None;
            self.owe_termination(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE.to_string());
        }
        let mut sync_read_streak: u8 = 0;
        let mut cycle_start_status = self.transaction_status;
        let mut cycle_had_work = false;
        let mut cycle_had_rollback = false;
        loop {
            if let Some(watch) = terminations.as_mut() {
                if watch.has_changed().unwrap_or(false) {
                    let terminate = watch.borrow_and_update().clone();
                    self.note_termination(&terminate);
                }
            }
            if backend_terminated
                .as_mut()
                .is_some_and(|rx| rx.has_changed().unwrap_or(false) && *rx.borrow_and_update())
            {
                backend_terminated = None;
                self.owe_termination(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE.to_string());
            }
            if let Some(pending) = &self.terminating {
                if at_ready_for_query || tokio::time::Instant::now() >= pending.deadline {
                    self.send_owed_termination().await;
                    break;
                }
            }
            tracing::trace!("Waiting for next message from client");
            // `Busy` never arms a deadline (`ConnectionTimeouts::armed_timer`).
            let activity = match (at_ready_for_query, self.transaction_status) {
                (false, _) => SessionActivity::Busy,
                (true, TransactionStatus::InTransaction) | (true, TransactionStatus::Failed) => {
                    SessionActivity::IdleInTransaction
                }
                (true, TransactionStatus::Idle) => SessionActivity::Idle,
            };
            let owed_by = self.terminating.as_ref().map(|pending| pending.deadline);
            // GH#40: an idle session (at ReadyForQuery, outside a block) is told
            // of a notification as soon as it arrives, not at its next query.
            let idle_listener = match (&self.notify_mailbox, activity) {
                (Some(mailbox), SessionActivity::Idle) => Some(Arc::clone(mailbox)),
                _ => None,
            };
            if idle_listener.is_some() && self.write_pending_notifications().await? {
                self.flush().await?;
            }
            let mut pre_parsed = if !self.buffer.is_empty() {
                self.parse_next_read_outcome(true).transpose()
            } else {
                None
            };
            if pre_parsed.is_none()
                && !at_ready_for_query
                && self.terminating.is_none()
                && idle_listener.is_none()
                && sync_read_streak < 8
            {
                self.buffer.reserve(4096);
                match self.stream.try_read_nonblocking(&mut self.buffer) {
                    Ok(Some(0)) => {
                        sync_read_streak = 0;
                        pre_parsed = Some(Ok(ReadOutcome::Eof));
                    }
                    Ok(Some(_)) => {
                        pre_parsed = self.parse_next_read_outcome(true).transpose();
                        if pre_parsed.is_some() {
                            sync_read_streak = sync_read_streak.saturating_add(1);
                        } else {
                            sync_read_streak = 0;
                        }
                    }
                    Ok(None) => {
                        sync_read_streak = 0;
                    }
                    Err(e) => {
                        sync_read_streak = 0;
                        pre_parsed = Some(Err(Error::network(format!("Read error: {e}"))));
                    }
                }
            } else if pre_parsed.is_some() {
                if sync_read_streak >= 8 {
                    sync_read_streak = 0;
                }
            } else {
                sync_read_streak = 0;
            }
            // `read_message_deadlined` is cancel-safe (module documentation
            // of that function): a dropped read consumed nothing.
            let outcome = match pre_parsed {
                Some(ready) => ready,
                None => {
                    sync_read_streak = 0;
                    tokio::select! {
                        biased;
                        outcome = self.read_message_deadlined(activity) => outcome,
                        terminated = next_backend_terminate(&mut backend_terminated) => {
                            if terminated {
                                backend_terminated = None;
                                self.owe_termination(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE.to_string());
                            }
                            continue;
                        }
                        terminate = next_termination(&mut terminations) => {
                            match terminate {
                                Some(terminate) => self.note_termination(&terminate),
                                // The registry is process-global and never dropped;
                                // a closed watch only stops the watching.
                                None => terminations = None,
                            }
                            continue;
                        }
                        () = sleep_until_owed(owed_by) => continue,
                        () = wait_for_notification(idle_listener.as_deref()) => continue,
                    }
                }
            };
            if let Some(st) = shard_ticket.as_mut() {
                st.on_message_received(self.stream.raw_tcp_fd());
            }
            match outcome {
                Ok(ReadOutcome::FastSimpleTxn(is_begin)) => {
                    if !self.prepared_statements.has_suspended_portal() {
                        if let Some(cancel) = &self.cancel_requested {
                            if cancel.load(std::sync::atomic::Ordering::Relaxed) {
                                cancel.store(false, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                    }
                    at_ready_for_query = true;
                    self.statement_error_reported = false;
                    self.execute_fast_simple_txn(is_begin).await?;
                    if !is_begin {
                        if self.transaction_status == TransactionStatus::Idle && !self.statement_error_reported {
                            self.database.storage.stats().increment_commit();
                        } else if self.transaction_status == TransactionStatus::Idle || self.statement_error_reported {
                            self.database.storage.stats().increment_rollback();
                        }
                    }
                    cycle_start_status = self.transaction_status;
                    cycle_had_work = false;
                    cycle_had_rollback = false;
                    self.statement_error_reported = false;
                    continue;
                }
                Ok(guc @ (ReadOutcome::FastSimpleGuc { .. } | ReadOutcome::FastSimpleGucApplied { .. })) => {
                    if !self.prepared_statements.has_suspended_portal() {
                        if let Some(cancel) = &self.cancel_requested {
                            if cancel.load(std::sync::atomic::Ordering::Relaxed) {
                                cancel.store(false, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                    }
                    at_ready_for_query = true;
                    self.statement_error_reported = false;
                    match guc {
                        ReadOutcome::FastSimpleGucApplied { close_stmt, tag } => {
                            let had_close = close_stmt.is_some();
                            if let Some(old_name) = close_stmt {
                                let _ = self.prepared_statements.remove_statement(&old_name);
                            }
                            self.send_command_complete_and_ready_with_close(tag, had_close).await?;
                        }
                        ReadOutcome::FastSimpleGuc {
                            close_stmt,
                            is_set,
                            sql,
                        } => {
                            let had_close = close_stmt.is_some();
                            if let Some(old_name) = close_stmt {
                                let _ = self.prepared_statements.remove_statement(&old_name);
                            }
                            self.execute_fast_simple_guc(had_close, is_set, sql).await?;
                        }
                        _ => {}
                    }
                    if self.transaction_status == TransactionStatus::Idle {
                        if self.statement_error_reported {
                            self.database.storage.stats().increment_rollback();
                        } else {
                            self.database.storage.stats().increment_commit();
                        }
                    }
                    cycle_start_status = self.transaction_status;
                    cycle_had_work = false;
                    cycle_had_rollback = false;
                    self.statement_error_reported = false;
                    if backend_terminated
                        .as_mut()
                        .is_some_and(|rx| rx.has_changed().unwrap_or(false) && *rx.borrow_and_update())
                    {
                        self.owe_termination(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE.to_string());
                    }
                    if self.terminating.is_some() && at_ready_for_query {
                        self.send_owed_termination().await;
                        break;
                    }
                    continue;
                }
                Ok(ReadOutcome::FastCloseSync(stmt_name)) => {
                    if !self.prepared_statements.has_suspended_portal() {
                        if let Some(cancel) = &self.cancel_requested {
                            if cancel.load(std::sync::atomic::Ordering::Relaxed) {
                                cancel.store(false, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                    }
                    at_ready_for_query = true;
                    let _ = self.prepared_statements.remove_statement(&stmt_name);
                    self.write_buf.clear();
                    self.write_buf.extend_from_slice(b"3\x00\x00\x00\x04");
                    self.encode_pending_notifications_into_write_buf();
                    self.encode_changed_shard_parameter_status();
                    self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                    self.write_buf.put_i32(5);
                    self.write_buf.put_u8(self.transaction_status as u8);
                    self.stream
                        .write_all(&self.write_buf)
                        .await
                        .map_err(|e| Error::network(format!("Failed to send message: {}", e)))?;
                    let next_frame_complete = self.buffer.get(1..5).is_some_and(|lb| {
                        let nlen = i32::from_be_bytes([
                            *lb.first().unwrap_or(&0),
                            *lb.get(1).unwrap_or(&0),
                            *lb.get(2).unwrap_or(&0),
                            *lb.get(3).unwrap_or(&0),
                        ]);
                        nlen >= 4
                            && 1usize
                                .checked_add(nlen as usize)
                                .is_some_and(|need| self.buffer.len() >= need)
                    });
                    if !next_frame_complete {
                        self.flush().await?;
                    }
                    if backend_terminated
                        .as_mut()
                        .is_some_and(|rx| rx.has_changed().unwrap_or(false) && *rx.borrow_and_update())
                    {
                        self.owe_termination(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE.to_string());
                    }
                    if self.terminating.is_some() && at_ready_for_query {
                        self.send_owed_termination().await;
                        break;
                    }
                    continue;
                }
                Ok(ReadOutcome::FusedParseDescSync(fused)) => {
                    if !self.prepared_statements.has_suspended_portal() {
                        if let Some(cancel) = &self.cancel_requested {
                            if cancel.load(std::sync::atomic::Ordering::Relaxed) {
                                cancel.store(false, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                    }
                    at_ready_for_query = true;
                    self.execute_fused_parse_describe_sync(fused).await?;
                    if backend_terminated
                        .as_mut()
                        .is_some_and(|rx| rx.has_changed().unwrap_or(false) && *rx.borrow_and_update())
                    {
                        self.owe_termination(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE.to_string());
                    }
                    if self.terminating.is_some() && at_ready_for_query {
                        self.send_owed_termination().await;
                        break;
                    }
                    continue;
                }
                Ok(ReadOutcome::FusedBindExecSync(fused)) => {
                    if !self.prepared_statements.has_suspended_portal() {
                        if let Some(cancel) = &self.cancel_requested {
                            if cancel.load(std::sync::atomic::Ordering::Relaxed) {
                                cancel.store(false, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                    }
                    at_ready_for_query = true;
                    self.execute_fused_bind_exec_sync(fused).await?;
                    continue;
                }
                Ok(ReadOutcome::Message(msg)) => {
                    tracing::debug!("Received message: {:?}", msg);
                    let keep_cancel_for_suspended_portal = matches!(msg, FrontendMessage::Execute { .. })
                        && self.prepared_statements.has_suspended_portal();
                    if !keep_cancel_for_suspended_portal {
                        if let Some(cancel) = &self.cancel_requested {
                            if cancel.load(std::sync::atomic::Ordering::Relaxed) {
                                cancel.store(false, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                    }
                    // Only the six messages that legitimately precede a `Sync`
                    // leave the session mid-pipeline. Everything else — `Query`,
                    // `Sync`, `Terminate`, and any message that has no business
                    // arriving here at all — ends at a ReadyForQuery (or ends
                    // the connection), so the next wait is a real idle wait and
                    // stays bounded. Listing the pipelining half explicitly,
                    // rather than the idle half, keeps an unexpected message
                    // from silently buying a peer an unbounded wait.
                    const EXEC_UNNAMED_ALL_AND_SYNC: &[u8; 15] =
                        b"E\x00\x00\x00\x09\x00\x00\x00\x00\x00S\x00\x00\x00\x04";
                    const DESC_PORTAL_EXEC_UNNAMED_AND_SYNC: &[u8; 22] =
                        b"D\x00\x00\x00\x06P\x00E\x00\x00\x00\x09\x00\x00\x00\x00\x00S\x00\x00\x00\x04";
                    let matched_fused_suffix = if self.buffer.starts_with(EXEC_UNNAMED_ALL_AND_SYNC) {
                        Some((EXEC_UNNAMED_ALL_AND_SYNC.len(), false))
                    } else if self.buffer.starts_with(DESC_PORTAL_EXEC_UNNAMED_AND_SYNC) {
                        Some((DESC_PORTAL_EXEC_UNNAMED_AND_SYNC.len(), true))
                    } else {
                        None
                    };
                    if !self.awaiting_sync_after_error
                        && self.authenticated
                        && self.terminating.is_none()
                        && crate::audit::sink::active().is_none()
                        && matches!(
                            &msg,
                            FrontendMessage::Bind {
                                portal_name,
                                statement_name,
                                ..
                            } if portal_name.is_empty() && self.can_fuse_unnamed_bind_execute_sync(statement_name)
                        )
                        && matched_fused_suffix.is_some()
                    {
                        if let Some((suffix_len, include_portal_describe)) = matched_fused_suffix {
                            let _ = self.buffer.split_to(suffix_len);
                            at_ready_for_query = true;
                            self.statement_error_reported = false;
                            if let FrontendMessage::Bind {
                                portal_name,
                                statement_name,
                                param_formats,
                                params,
                                result_formats,
                            } = msg
                            {
                                self.handle_fused_bind_execute_sync(
                                    portal_name,
                                    statement_name,
                                    param_formats,
                                    params,
                                    result_formats,
                                    include_portal_describe,
                                )
                                .await?;
                            }
                            if self.transaction_status == TransactionStatus::Idle {
                                if self.statement_error_reported || cycle_start_status == TransactionStatus::Failed {
                                    self.database.storage.stats().increment_rollback();
                                } else {
                                    self.database.storage.stats().increment_commit();
                                }
                            }
                            cycle_start_status = self.transaction_status;
                            cycle_had_work = false;
                            cycle_had_rollback = false;
                            self.statement_error_reported = false;
                        }
                        if backend_terminated
                            .as_mut()
                            .is_some_and(|rx| rx.has_changed().unwrap_or(false) && *rx.borrow_and_update())
                        {
                            self.owe_termination(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE.to_string());
                        }
                        if self.terminating.is_some() && at_ready_for_query {
                            self.send_owed_termination().await;
                            break;
                        }
                        continue;
                    }
                    if !self.awaiting_sync_after_error
                        && self.authenticated
                        && self.terminating.is_none()
                        && crate::audit::sink::active().is_none()
                        && !self.implicit_transaction
                        && self.transaction_status != TransactionStatus::Failed
                        && !crate::session::scoped::statement_notices_pending()
                        && !self.session_is_read_only()
                    {
                        if let FrontendMessage::Query { ref query } = msg {
                            let trimmed_q = query.trim();
                            let trimmed_no_semi = trimmed_q.strip_suffix(';').unwrap_or(trimmed_q).trim_end();
                            let fast_txn = if trimmed_no_semi.eq_ignore_ascii_case("BEGIN") {
                                Some(true)
                            } else if trimmed_no_semi.eq_ignore_ascii_case("COMMIT")
                                || trimmed_no_semi.eq_ignore_ascii_case("END")
                            {
                                Some(false)
                            } else {
                                None
                            };
                            match fast_txn {
                                Some(true) if self.transaction_status == TransactionStatus::Idle => {
                                    at_ready_for_query = true;
                                    self.execute_fast_simple_txn(true).await?;
                                    if backend_terminated
                                        .as_mut()
                                        .is_some_and(|rx| rx.has_changed().unwrap_or(false) && *rx.borrow_and_update())
                                    {
                                        self.owe_termination(
                                            crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE.to_string(),
                                        );
                                    }
                                    if self.terminating.is_some() && at_ready_for_query {
                                        self.send_owed_termination().await;
                                        break;
                                    }
                                    continue;
                                }
                                Some(false) if self.transaction_status == TransactionStatus::InTransaction => {
                                    at_ready_for_query = true;
                                    self.statement_error_reported = false;
                                    self.execute_fast_simple_txn(false).await?;
                                    if self.transaction_status == TransactionStatus::Idle
                                        && !self.statement_error_reported
                                    {
                                        self.database.storage.stats().increment_commit();
                                    } else if self.transaction_status == TransactionStatus::Idle
                                        || self.statement_error_reported
                                    {
                                        self.database.storage.stats().increment_rollback();
                                    }
                                    cycle_start_status = self.transaction_status;
                                    cycle_had_work = false;
                                    cycle_had_rollback = false;
                                    self.statement_error_reported = false;
                                    if backend_terminated
                                        .as_mut()
                                        .is_some_and(|rx| rx.has_changed().unwrap_or(false) && *rx.borrow_and_update())
                                    {
                                        self.owe_termination(
                                            crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE.to_string(),
                                        );
                                    }
                                    if self.terminating.is_some() && at_ready_for_query {
                                        self.send_owed_termination().await;
                                        break;
                                    }
                                    continue;
                                }
                                _ => {}
                            }
                        }
                    }
                    at_ready_for_query = !matches!(
                        msg,
                        FrontendMessage::Parse { .. }
                            | FrontendMessage::Bind { .. }
                            | FrontendMessage::Describe { .. }
                            | FrontendMessage::Execute { .. }
                            | FrontendMessage::Close { .. }
                            | FrontendMessage::Flush
                    );
                    match &msg {
                        FrontendMessage::Query { query } => {
                            cycle_had_work = true;
                            self.statement_error_reported = false;
                            let trimmed = query.trim_start();
                            cycle_had_rollback = trimmed.len() >= 8
                                && trimmed.get(..8).is_some_and(|p| p.eq_ignore_ascii_case("ROLLBACK"));
                        }
                        FrontendMessage::Execute { .. } => {
                            cycle_had_work = true;
                        }
                        _ => {}
                    }
                    if self.awaiting_sync_after_error {
                        self.handle_message_while_awaiting_sync(msg).await?;
                        if at_ready_for_query {
                            if self.transaction_status == TransactionStatus::Idle && cycle_had_work {
                                self.database.storage.stats().increment_rollback();
                            }
                            cycle_start_status = self.transaction_status;
                            cycle_had_work = false;
                            cycle_had_rollback = false;
                            self.statement_error_reported = false;
                        }
                        continue;
                    }

                    self.dispatch_message(msg).await?;
                    if at_ready_for_query {
                        if self.transaction_status == TransactionStatus::Idle && cycle_had_work {
                            if self.statement_error_reported
                                || cycle_had_rollback
                                || cycle_start_status == TransactionStatus::Failed
                            {
                                self.database.storage.stats().increment_rollback();
                            } else {
                                self.database.storage.stats().increment_commit();
                            }
                        }
                        cycle_start_status = self.transaction_status;
                        cycle_had_work = false;
                        cycle_had_rollback = false;
                        self.statement_error_reported = false;
                    }
                    if backend_terminated
                        .as_mut()
                        .is_some_and(|rx| rx.has_changed().unwrap_or(false) && *rx.borrow_and_update())
                    {
                        self.owe_termination(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE.to_string());
                    }
                    if self.terminating.is_some() && at_ready_for_query {
                        self.send_owed_termination().await;
                        break;
                    }
                }
                Ok(ReadOutcome::Eof) => {
                    // Connection closed gracefully
                    tracing::info!("Client disconnected");
                    break;
                }
                Ok(ReadOutcome::Expired(expired)) => {
                    // `expired` is the TIMER that fired (c2), so a session
                    // sitting in a block with only `idle_session_timeout`
                    // configured is told 57P05, and 25P03 only when the
                    // in-transaction budget was the one armed.
                    let (code, message) = match expired {
                        SessionActivity::IdleInTransaction => (
                            sqlstate::IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
                            "terminating connection due to idle-in-transaction timeout",
                        ),
                        _ => (
                            sqlstate::IDLE_SESSION_TIMEOUT,
                            "terminating connection due to idle-session timeout",
                        ),
                    };
                    tracing::info!(session_id = ?self.session_id, "{}", message);
                    // Bounded teardown: a peer that stopped reading must not
                    // become the new immortal await.
                    //
                    // sprinter 263befdf85ca (b): the bound used to be the
                    // budget that JUST EXPIRED, which is the one number it
                    // must not be. With `idle_session_timeout = 1h`, a peer
                    // that stops reading at expiry holds its connection slot
                    // for another HOUR while this write blocks — the slot the
                    // timeout exists to reclaim. `[server] close_timeout`
                    // (default 5s) is a separate, short budget for teardown
                    // writes on every forced-disconnect path here; both idle
                    // timers land on this one site.
                    let budget = self.teardown_write_budget();
                    let _ = tokio::time::timeout(budget, async {
                        // ErrorResponse only — `send_error` would append a
                        // ReadyForQuery to a connection that is closing.
                        let _ = self.send_error_message("FATAL", code, message, None, None).await;
                        let _ = self.flush().await;
                    })
                    .await;
                    break;
                }
                Err(e) => {
                    tracing::error!("Error reading message: {}", e);
                    break;
                }
            }
        }

        Ok(())
    }

    /// Whether this session is read-only, as `transaction_read_only` and the
    /// startup `default_transaction_read_only` report it: on a physical
    /// standby (every posture), and (spec P5.1 §11.E) on a primary a promoted
    /// standby fenced — the posture's fence, or the engine's write gate,
    /// which a fenced directory's open fences with no posture to say so.
    pub(super) fn session_is_read_only(&self) -> bool {
        crate::standby_posture::in_recovery(Some(self.database.storage.as_ref()))
            || crate::standby_posture::is_fenced()
            || self.database.storage.write_gate().is_fenced()
    }

    /// GH#28: this connection's effective policy — the session's `SET`
    /// overrides (if any were ever issued on this connection) layered over
    /// the listener policy. `authentication_timeout` is never overridable.
    pub(super) fn effective_timeouts(&self) -> ConnectionTimeouts {
        let mut timeouts = self.policy.timeouts.clone();
        if self.idle_guc_overridden {
            if let Ok((idle, in_txn)) = self.database.session_timeout_gucs(self.session_id) {
                if let Some(ms) = idle {
                    timeouts.idle_session_timeout = std::time::Duration::from_millis(ms);
                }
                if let Some(ms) = in_txn {
                    timeouts.idle_in_transaction_session_timeout = std::time::Duration::from_millis(ms);
                }
            }
        }
        timeouts
    }

    /// sprinter 263befdf85ca (b): how long a TEARDOWN write may block.
    ///
    /// The FATAL this server owes a client it is about to disconnect is
    /// written to a peer that may have stopped reading — so the write is
    /// bounded, and the bound must be SHORT and independent of the timeout
    /// that fired. It used to be the expired idle budget itself
    /// (`effective_read_deadline`, removed with this), which meant
    /// `idle_session_timeout = 1h` let a peer hold its connection slot for
    /// another hour after the timeout that exists to reclaim that slot.
    ///
    /// `[server] close_timeout`, listener-scoped (never `SET`-able: a session
    /// must not be able to lengthen its own teardown). `ZERO` is not
    /// "unbounded" — there is deliberately no unbounded setting here — it
    /// falls back to the 1 s floor this path already used.
    fn teardown_write_budget(&self) -> std::time::Duration {
        let configured = self.policy.timeouts.close_timeout;
        if configured.is_zero() {
            std::time::Duration::from_secs(1)
        } else {
            configured
        }
    }

    /// GH#28 (c2): which timer the next wait in `activity` arms, and its
    /// budget (`None` = unbounded) — `ConnectionTimeouts::armed_timer` over
    /// the EFFECTIVE policy (session override > listener). The timer named
    /// here is what `ReadOutcome::Expired` carries on expiry.
    pub(super) fn effective_armed_timer(
        &self,
        activity: SessionActivity,
    ) -> Option<(SessionActivity, std::time::Duration)> {
        if !self.idle_guc_overridden {
            return self.policy.timeouts.armed_timer(activity);
        }
        self.effective_timeouts().armed_timer(activity)
    }

    /// Dispatch ONE frontend message and render any failure the way the client
    /// actually receives it: an `ErrorResponse` carrying the mapped SQLSTATE,
    /// followed (simple query) by `ReadyForQuery`.
    ///
    /// This is the connection loop's body, extracted so the loop and the
    /// in-crate wire tests share ONE definition of "what the client sees".
    /// `handle_message` alone is NOT that contract: only the row-returning and
    /// `SET` arms of [`Self::handle_single_query`] answer their own errors
    /// inline — a failing DDL/DML statement deliberately PROPAGATES so a
    /// multi-statement simple query aborts on the first failure (PostgreSQL
    /// implicit-transaction semantics), and the wire error is rendered here.
    /// A test that called `handle_message` and unwrapped would pin a layer no
    /// PostgreSQL client ever talks to.
    pub(super) async fn dispatch_message(&mut self, msg: FrontendMessage) -> Result<()> {
        let wait_for_sync = Self::message_requires_sync_after_error(&msg);
        enum LazyErrSql {
            None,
            Owned(String),
            Portal(String),
        }
        let err_sql = match &msg {
            FrontendMessage::Query { query } => {
                let q = query.trim();
                if q.eq_ignore_ascii_case("BEGIN") || q.eq_ignore_ascii_case("COMMIT") {
                    LazyErrSql::None
                } else {
                    LazyErrSql::Owned(query.clone())
                }
            }
            FrontendMessage::Parse { query, .. } => LazyErrSql::Owned(query.clone()),
            FrontendMessage::Execute { portal_name, .. } => LazyErrSql::Portal(portal_name.clone()),
            _ => LazyErrSql::None,
        };
        // Spec P2.1: each message is one client request with its own slot
        // for a commit its standbys did not confirm (`sync_timeout_action =
        // "fail"`), turned into this request's error where it would have
        // reported success (`send_command_complete`, `close_implicit_block`).
        let handled = crate::storage::replication_wait::report_scope(self.handle_message(msg)).await;
        if let Err(e) = handled {
            tracing::error!("Error handling message: {}", e);
            let resolved_portal_sql = match &err_sql {
                LazyErrSql::Portal(name) => self.prepared_statements.portal_query(name),
                _ => None,
            };
            let stmt_sql_ref: Option<&str> = match &err_sql {
                LazyErrSql::Owned(s) => Some(s.as_str()),
                LazyErrSql::Portal(_) => resolved_portal_sql.as_deref(),
                LazyErrSql::None => None,
            };
            self.send_error_for_query_with_sql(&e, wait_for_sync, stmt_sql_ref)
                .await?;
            if wait_for_sync {
                self.awaiting_sync_after_error = true;
            }
        }
        Ok(())
    }

    async fn handle_message_while_awaiting_sync(&mut self, msg: FrontendMessage) -> Result<()> {
        match msg {
            FrontendMessage::Sync => {
                self.awaiting_sync_after_error = false;
                self.send_ready_for_query().await
            }
            FrontendMessage::Terminate => Ok(()),
            _ => {
                tracing::debug!("Discarding frontend message until Sync after extended-query error");
                Ok(())
            }
        }
    }

    fn message_requires_sync_after_error(msg: &FrontendMessage) -> bool {
        matches!(
            msg,
            FrontendMessage::Parse { .. }
                | FrontendMessage::Bind { .. }
                | FrontendMessage::Execute { .. }
                | FrontendMessage::Describe { .. }
                | FrontendMessage::Close { .. }
        )
    }

    /// Handle startup sequence
    // SAFETY: Buffer indices [0..3] are guarded by self.buffer.len() >= 4 check.
    #[allow(clippy::indexing_slicing)]
    async fn handle_startup(&mut self) -> StartupResult<()> {
        for _probe_attempt in 0..3 {
            // Check if we have initial data in the buffer (passed from server after reading 8 bytes)
            // This happens when client sends StartupMessage directly without SSLRequest
            let len_buf: [u8; 4];
            if self.buffer.len() >= 4 {
                // Length was already read by server and passed to us
                len_buf = [self.buffer[0], self.buffer[1], self.buffer[2], self.buffer[3]];
            } else {
                // Read startup message length from stream
                let mut buf = [0u8; 4];
                self.stream
                    .read_exact(&mut buf)
                    .await
                    .map_err(|e| Error::network(format!("Failed to read startup length: {}", e)))?;
                len_buf = buf;
                self.buffer.extend_from_slice(&len_buf);
            }

            let len = i32::from_be_bytes(len_buf) as usize;

            // Validate before allocating: this runs pre-authentication, so an
            // unchecked length here is a remote 2 GiB allocation (or, negative
            // reinterpreted, effectively unbounded). Mirrors parse_startup().
            if !(8..=super::messages::MAX_STARTUP_MESSAGE_LEN).contains(&len) {
                return Err(Error::protocol(format!(
                    "Invalid startup message length {} (max {})",
                    len as i64,
                    super::messages::MAX_STARTUP_MESSAGE_LEN
                ))
                .into());
            }

            // Calculate how many bytes we still need to read
            let bytes_in_buffer = self.buffer.len();
            let bytes_needed = len.saturating_sub(bytes_in_buffer);

            if bytes_needed > 0 {
                let mut remaining_buf = vec![0u8; bytes_needed];
                self.stream
                    .read_exact(&mut remaining_buf)
                    .await
                    .map_err(|e| Error::network(format!("Failed to read startup message: {}", e)))?;
                self.buffer.extend_from_slice(&remaining_buf);
            }

            // Direct-stream SSLRequest / GSSENCRequest fallback (when constructed
            // without PgServer::negotiate, e.g. Unix domain socket or duplex tests):
            // decline with 'N' so the client proceeds with plaintext StartupMessage.
            if len == 8 && self.buffer.len() >= 8 {
                let code = i32::from_be_bytes([self.buffer[4], self.buffer[5], self.buffer[6], self.buffer[7]]);
                if code == super::ssl::SSL_REQUEST_CODE || code == super::ssl::GSSENC_REQUEST_CODE {
                    let tail = self.buffer.split_off(8);
                    self.buffer = tail;
                    self.stream
                        .write_all(b"N")
                        .await
                        .map_err(|e| Error::network(format!("Failed to send encryption rejection: {}", e)))?;
                    self.flush().await?;
                    continue;
                }
            }

            // Spec R5.1: a CancelRequest that came through TLS (the clear one is served in
            // `PgServer::negotiate`). Nothing more is asked of this connection.
            if len == 16 && self.buffer.len() >= 16 {
                let word = |at: usize| {
                    i32::from_be_bytes([
                        self.buffer[at],
                        self.buffer[at + 1],
                        self.buffer[at + 2],
                        self.buffer[at + 3],
                    ])
                };
                if word(4) == super::ssl::CANCEL_REQUEST_CODE {
                    crate::session::scoped::request_cancel(word(8), word(12));
                    return Err(Error::network("a cancel request: nothing more to do").into());
                }
            }
            break;
        }

        // Parse startup message
        let msg = FrontendMessage::parse_startup(&mut self.buffer)?
            .ok_or_else(|| Error::protocol("Invalid startup message"))?;

        if let FrontendMessage::Startup {
            protocol_version,
            params,
        } = msg
        {
            tracing::info!("Protocol version: {}, params: {:?}", protocol_version, params);

            self.username = params.get("user").cloned();

            // PostgreSQL requires the `user` startup parameter and refuses the
            // connection without it (08P01), so Nano does too. This runs BEFORE
            // the database-name RESOLUTION below, which falls back to this very
            // parameter. (The database name's VALIDATION moved after
            // authentication — sprinter c5afe5e41eac; this refusal did not, and
            // must not: PostgreSQL's postmaster rejects a packet with no `user`
            // in `ProcessStartupPacket`, before any authentication method is
            // even selected, and it leaks nothing — the peer is being told
            // about its OWN packet.)
            //
            // HDB-009: the login role used to be threaded onto the session
            // right here — BEFORE authentication — so a connection that then
            // failed its password check had already written a SQL identity onto
            // a reusable engine session. It is published after the auth match
            // instead (see below); `"$user"` search_path expansion (I-USER)
            // still works because no statement can run before that point.
            if !self.username.as_deref().is_some_and(|user| !user.is_empty()) {
                return Err(Error::protocol("no PostgreSQL user name specified in startup packet").into());
            }

            // Bug 5 — the requested database name. RESOLVED here (the startup
            // packet is the only place it exists) but VALIDATED after
            // authentication; see the check below the auth match.
            //
            // An empty or missing `database` falls back to the user name, which
            // is PostgreSQL's own server-side rule — `ProcessStartupPacket`
            // ends with `if (port->database_name[0] == '\0')
            // port->database_name = port->user_name;` — and is what libpq's
            // `dbname` default relies on. The `filter` reproduces the
            // `[0] == '\0'` half: an explicitly EMPTY `database` is "absent",
            // not "a database named ''".
            let requested_database = params
                .get("database")
                .filter(|name| !name.is_empty())
                .or_else(|| params.get("user"))
                .cloned();

            // The admin socket's own login (`crate::admin::login`): the
            // server's user as the built-in superuser needs no password, and
            // nothing on that socket is trusted.
            let peer_login = self.admin_socket_login().await?;

            // Send authentication request
            match self.auth_manager.method() {
                _ if peer_login => {}
                AuthMethod::Trust => {
                    self.authenticated = true;
                    self.send_auth_ok().await?;
                }
                AuthMethod::CleartextPassword => {
                    self.send_message(BackendMessage::Authentication(AuthenticationMessage::CleartextPassword))
                        .await?;
                    self.flush().await?; // Client must read challenge before responding

                    // Wait for password message
                    if let Some(FrontendMessage::PasswordMessage { password }) = self.read_message().await? {
                        // Owned: the uniform rejection below needs the name
                        // after `&mut self` has been reborrowed for the reply.
                        let username = self
                            .username
                            .clone()
                            .ok_or_else(|| Error::authentication("No username provided"))?;

                        let role = self.role_login_credentials(&username);
                        if self.auth_manager.verify_cleartext_with(&username, &password, role)? {
                            self.authenticated = true;
                            self.send_auth_ok().await?;
                        } else {
                            return Err(Self::password_rejection(&username));
                        }
                    } else {
                        return Err(Error::protocol("Expected password message").into());
                    }
                }
                AuthMethod::Md5 => {
                    // PostgreSQL MD5 authentication (AuthenticationMD5Password).
                    // Send a random 4-byte salt challenge, then verify the
                    // client's md5 response against the stored shadow. Fail
                    // closed: a wrong or absent password is rejected. The match
                    // is exhaustive over all four AuthMethod variants — there is
                    // deliberately no catch-all, so a new method cannot silently
                    // fall through to an authenticated state.
                    let salt: [u8; 4] = rand::random();
                    self.send_message(BackendMessage::Authentication(AuthenticationMessage::Md5Password {
                        salt,
                    }))
                    .await?;
                    self.flush().await?; // Client must read challenge before responding

                    // Wait for password message
                    if let Some(FrontendMessage::PasswordMessage { password }) = self.read_message().await? {
                        // Owned: the uniform rejection below needs the name
                        // after `&mut self` has been reborrowed for the reply.
                        let username = self
                            .username
                            .clone()
                            .ok_or_else(|| Error::authentication("No username provided"))?;

                        if self.auth_manager.verify_md5_response(&username, &password, &salt)? {
                            self.authenticated = true;
                            self.send_auth_ok().await?;
                        } else {
                            return Err(Self::password_rejection(&username));
                        }
                    } else {
                        return Err(Error::protocol("Expected password message").into());
                    }
                }
                AuthMethod::ScramSha256 => {
                    // Initiate SCRAM-SHA-256 authentication
                    self.handle_scram_authentication().await?;
                }
            }

            // HDB-009: publish the AUTHENTICATED principal onto the session —
            // only here, on the success path every arm of the match above falls
            // through to. This name is what `current_user`, `session_user`,
            // `current_role`, `current_setting('session_authorization')` and
            // `SHOW session_authorization` answer for this connection, what
            // keys its result-cache entries, and what a `"$user"` search_path
            // entry expands to. A rejected credential returns above and never
            // reaches this line. Trust mode publishes the client-supplied name
            // as sent, exactly as PostgreSQL does — truncated, as PostgreSQL
            // also does, to the 63-byte identifier limit
            // (`Session::LOGIN_NAME_MAX_BYTES`), because on a trust listener
            // the name is chosen by the client and is now cloned per statement.
            self.database
                .set_session_login_user(self.session_id, self.username.clone())?;
            self.publish_origin();

            // sprinter f4f5d450e816: the startup packet is where EVERY driver
            // sends `application_name` (psycopg, JDBC, node-postgres and sqlx
            // all do it by default), so honouring only `SET application_name`
            // would have left the common case dead. Published on the same
            // post-authentication line as the login identity, and from the same
            // client-asserted source, so it is truncated the same way.
            if let Some(app) = params.get("application_name").filter(|v| !v.is_empty()) {
                let _ = self.database.set_session_application_name(self.session_id, app);
            }
            // `pg_stat_activity.client_addr` / `client_port` stay NULL: this
            // handler is constructed from an already-accepted stream and never
            // sees the peer address. Plumbing it through is a listener change
            // with no bearing on either item's contract, so it is left as a
            // recorded gap rather than guessed at.

            // sprinter c5afe5e41eac: the database/tenant name is validated
            // HERE — after every authentication arm above has succeeded, and
            // before the ParameterStatus burst.
            //
            // It used to run BEFORE the authentication request was even sent.
            // The comment it carried ("this runs BEFORE the database-name
            // check below, which falls back to this very parameter") was about
            // the `user`-presence check, and what it was protecting is
            // untouched: a startup packet with no `user` is still refused
            // first, and an unknown database still refuses the connection
            // before a single statement can run. Fail-closed is preserved.
            //
            // What changed is WHO can observe the answer. With the check ahead
            // of authentication, an unknown name got a FATAL that named the
            // condition and ZERO authentication messages, while a known name
            // got the full SCRAM/password exchange — so an unauthenticated
            // peer could enumerate tenants (and, via libpq's `dbname` = user
            // default, accounts) one connection per guess. PostgreSQL resolves
            // the database in `InitPostgres`, AFTER `PerformAuthentication`,
            // and answers ERRCODE_UNDEFINED_DATABASE; that is what this is.
            //
            // The fallback to the user name is kept (PostgreSQL has it too,
            // see above) because once the peer is authenticated it discloses
            // nothing: the name it is told about is one it just proved it owns.
            // sprinter 6bc4a4040eb7 (phase B1): a branch can be selected at
            // startup, two ways, and is bound on THIS session only.
            //
            // * `database=<db>@<branch>`. The WHOLE value is resolved first,
            //   exactly as before (reserved name or tenant name) — if it
            //   resolves it means what it always meant and selects no branch,
            //   so a tenant whose own name contains `@` is untouched. Otherwise
            //   it is split at the FIRST `@`: `<db>` must resolve as before and
            //   `<branch>` must be an ACTIVE branch. HeliosProxy relays the
            //   startup packet verbatim and keys its pools and result cache on
            //   `database`, so a branch named here stays isolated through the
            //   proxy with no proxy change.
            // * `options=-c heliosdb.branch=<branch>` — PostgreSQL's standard
            //   way to set a parameter at startup, validated like `USE BRANCH`.
            //
            // Either part failing, or the two forms naming different branches,
            // is FATAL 3D000 before ReadyForQuery. The `database` form answers
            // PostgreSQL's own `database "<value>" does not exist` and logs the
            // reason, the way the tenant path does.
            let options_branch = params
                .get("options")
                .and_then(|options| startup_options_branch(options));
            let mut startup_branch: Option<String> = None;
            if let Some(requested) = requested_database {
                let requested = if self.database.database_name_is_valid(&requested) {
                    requested
                } else {
                    // EVERY `@` is a candidate split point (B1 fix pass): a
                    // tenant whose own name contains `@` (`a@b`) must still be
                    // able to select a branch (`a@b@dev`). A split is accepted
                    // only when exactly ONE of them resolves — the database part
                    // as before AND the branch part to an active branch; two
                    // that both resolve are ambiguous and refused.
                    let mut resolved = requested.match_indices('@').filter_map(|(at, _)| {
                        let database = requested.get(..at)?;
                        let branch = requested.get(at + 1..)?;
                        (self.database.database_name_is_valid(database)
                            && self.database.storage.active_branch_exists(branch))
                        .then_some((database, branch))
                    });
                    let first = resolved.next();
                    let ambiguous = resolved.next().is_some();
                    let Some((database, branch)) = first.filter(|_| !ambiguous) else {
                        tracing::debug!(
                            database = ?requested,
                            ambiguous,
                            "refusing connection: the database names no tenant, and not exactly one \
                             `<db>@<branch>` split resolves"
                        );
                        return Err(StartupError::UndefinedDatabase(format!(
                            "database \"{requested}\" does not exist"
                        )));
                    };
                    startup_branch = Some(branch.to_string());
                    database.to_string()
                };
                if let (Some(from_database), Some(from_options)) =
                    (startup_branch.as_deref(), options_branch.as_deref())
                {
                    if from_database != from_options {
                        return Err(StartupError::UndefinedDatabase(format!(
                            "branch \"{from_database}\" (from database) and branch \"{from_options}\" (from \
                             options heliosdb.branch) disagree; name one branch"
                        )));
                    }
                }

                // sprinter d03de7fc3b22 — THE KEYSTONE, and the whole reason
                // this item was unblockable before v4.38.0.
                //
                // The line above already resolves the requested name against
                // TENANT NAMES (`EmbeddedDatabase::database_name_is_valid` ->
                // `tenant_manager.list_tenants()`), and sprinter c5afe5e41eac
                // already moved that resolution to HERE, after every
                // authentication arm. So "database name == tenant name" is this
                // server's shipped definition and this is already the first
                // point at which a connection's tenant is knowable: nothing had
                // to be invented, only recorded.
                //
                // Recording it is what turns `max_qps` and every RLS gate from
                // dead code into per-connection enforcement — until now they
                // resolved through `TenantManager::current_context`, one
                // process-global slot no wire handler has ever written.
                //
                // `self.username` is the identity the arms above just
                // AUTHENTICATED, so the bound context's `user_id` (what
                // `current_tenant_user()` answers, and what a policy such as
                // `owner = current_tenant_user()` is evaluated against) is a
                // proved name on a password/SCRAM listener — never the
                // `database` parameter, which is client-asserted.
                //
                // A reserved name (`heliosdb`, `postgres`) binds nothing and
                // keeps today's behaviour exactly; see `bind_session_tenant`
                // for why "no binding" rather than "bound to no tenant".
                let login = self.username.clone().unwrap_or_default();
                if let Err(e) = self.database.bind_session_tenant(self.session_id, &requested, &login) {
                    // The only failure `bind_session_tenant` reports is a spent
                    // `max_connections` budget. FATAL, raised before the
                    // ParameterStatus burst — which is where PostgreSQL refuses
                    // one too (`InitProcess`).
                    //
                    // The WIRE message is PostgreSQL's own wording and nothing
                    // more: the internal text names the tenant's UUID, which the
                    // peer has no business learning from a refusal. It goes to
                    // the log instead.
                    tracing::warn!(database = %requested, error = %e, "refusing connection: tenant connection limit");
                    return Err(StartupError::TooManyConnections(format!(
                        "too many connections for database \"{requested}\""
                    )));
                }
                // Privileges: a role in the catalog needs CONNECT on the database.
                if let Err(refusal) = self.database.check_connect_privilege(&login, &requested) {
                    return Err(StartupError::InsufficientPrivilege(refusal));
                }
                self.database_name = requested;
            }
            if let Err(e) = crate::audit::sink::preflight(Some(crate::audit::chain::EventClass::Connection)) {
                return Err(StartupError::AuditRefused(e.to_string()));
            }
            let _ = self
                .database
                .set_session_database_name(self.session_id, &self.database_name);

            // sprinter 6bc4a4040eb7 (B1): bind the startup branch, if any, on
            // THIS session. The `database` form was resolved ACTIVE above; the
            // `options` form is resolved here, by the same resolver `USE BRANCH`
            // uses. A refusal (including a drop that raced the resolution) is
            // FATAL 3D000, still before the ParameterStatus burst.
            if let Some(branch) = startup_branch.or(options_branch) {
                if let Err(e) = self.database.bind_session_startup_branch(self.session_id, &branch) {
                    tracing::debug!(branch = ?branch, error = %e, "refusing connection: startup branch is not active");
                    return Err(StartupError::UndefinedDatabase(format!(
                        "branch \"{branch}\" {}; SHOW BRANCHES lists the branches you can use",
                        crate::error::BRANCH_NOT_ACTIVE_MARKER
                    )));
                }
            }

            if let Some(iso) = params.get("default_transaction_isolation").cloned().or_else(|| {
                params
                    .get("options")
                    .and_then(|opts| startup_options_param(opts, "default_transaction_isolation"))
            }) {
                let _ = self
                    .database
                    .set_session_default_isolation_by_name(self.session_id, &iso);
            }
            if let Some(ro) = params.get("default_transaction_read_only").cloned().or_else(|| {
                params
                    .get("options")
                    .and_then(|opts| startup_options_param(opts, "default_transaction_read_only"))
            }) {
                let _ = self
                    .database
                    .set_session_default_read_only_by_name(self.session_id, &ro);
            }

            let lookup_startup_guc = |target: &str| -> Option<String> {
                params
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(target))
                    .map(|(_, v)| v.clone())
                    .or_else(|| {
                        params
                            .get("options")
                            .and_then(|opts| startup_options_param(opts, target))
                    })
            };
            let mut startup_wf = self.session_wire_format();
            if let Some(raw_enc) = lookup_startup_guc("client_encoding") {
                startup_wf.client_encoding = super::wire_format::validate_client_encoding(&raw_enc)
                    .map_err(|e| StartupError::InvalidParameterValue(e.message))?;
            }
            if let Some(raw_ds) = lookup_startup_guc("DateStyle") {
                startup_wf.datestyle = super::wire_format::parse_datestyle(&raw_ds, &startup_wf.datestyle)
                    .map_err(|e| StartupError::InvalidParameterValue(e.message))?;
            }
            if let Some(raw_tz) = lookup_startup_guc("TimeZone") {
                let (tz, off) = super::wire_format::parse_timezone(&raw_tz)
                    .map_err(|e| StartupError::InvalidParameterValue(e.message))?;
                startup_wf.timezone = tz;
                startup_wf.timezone_offset_secs = off;
            }
            if let Some(raw_is) = lookup_startup_guc("IntervalStyle") {
                startup_wf.intervalstyle = super::wire_format::parse_intervalstyle(&raw_is)
                    .map_err(|e| StartupError::InvalidParameterValue(e.message))?;
            }
            if let Some(raw_bo) = lookup_startup_guc("bytea_output") {
                startup_wf.bytea_output = super::wire_format::parse_bytea_output(&raw_bo)
                    .map_err(|e| StartupError::InvalidParameterValue(e.message))?;
            }
            if let Some(raw_efd) = lookup_startup_guc("extra_float_digits") {
                startup_wf.extra_float_digits = super::wire_format::parse_extra_float_digits(&raw_efd)
                    .map_err(|e| StartupError::InvalidParameterValue(e.message))?;
            }
            self.set_session_wire_format(startup_wf.clone());

            // Send parameter status messages
            self.send_parameter_status("server_version", &crate::sql::params::pg_server_version_string())
                .await?;
            self.send_parameter_status("server_encoding", "UTF8").await?;
            self.send_parameter_status("client_encoding", &startup_wf.client_encoding)
                .await?;
            self.send_parameter_status("DateStyle", &startup_wf.datestyle).await?;
            self.send_parameter_status("TimeZone", &startup_wf.timezone).await?;
            self.send_parameter_status("IntervalStyle", &startup_wf.intervalstyle)
                .await?;
            self.send_parameter_status("integer_datetimes", "on").await?;
            let startup_app_name = self
                .database
                .session_application_name(self.session_id)
                .unwrap_or_default();
            self.send_parameter_status("application_name", &startup_app_name)
                .await?;
            let startup_auth = self.username.clone().unwrap_or_default();
            if !startup_auth.is_empty() {
                self.send_parameter_status("session_authorization", &startup_auth)
                    .await?;
            }
            // Advertise standard_conforming_strings=on (the PostgreSQL default
            // since 9.1, and what Nano's lexer actually implements: backslashes
            // in regular '...' literals are ordinary characters). Drivers such
            // as psycopg2 read this at connect time; when it is ABSENT they
            // assume the legacy off behaviour and DOUBLE every backslash in
            // bytea/text literals (`'\x00..'::bytea` -> `'\\x00..'::bytea`),
            // which the (correctly conforming) lexer then decodes via bytea
            // escape format into the wrong bytes — silently corrupting BLOB/RAW
            // round-trips. Sending it makes those drivers emit single-backslash
            // literals that Nano decodes correctly.
            self.send_parameter_status("standard_conforming_strings", "on").await?;
            // Spec P1.3 (plan §D8): PostgreSQL 14's GUC_REPORT `in_hot_standby`,
            // exactly `on` on a physical standby (in every posture — a session
            // on the placeholder of a standby that has no store yet included)
            // and `off` everywhere else. A proxy and libpq's
            // `target_session_attrs` tell a standby from a primary by it
            // without a query. Never an error: readiness is a statement-level
            // answer (`heliosdb_require_ready()`), never a startup refusal.
            let hot_standby = crate::standby_posture::in_recovery(Some(self.database.storage.as_ref()));
            self.send_parameter_status("in_hot_standby", if hot_standby { "on" } else { "off" })
                .await?;
            // Spec P5.1 §11.E: PostgreSQL 14's other GUC_REPORT of the
            // read-write decision. `on` on a standby and on a fenced primary
            // (which is NOT in hot standby: `in_hot_standby` stays `off`), so
            // libpq's `target_session_attrs=read-write` skips a superseded
            // primary without a query.
            let read_only = self.session_is_read_only();
            self.send_parameter_status("default_transaction_read_only", if read_only { "on" } else { "off" })
                .await?;

            // Item 10: advertise the helios.* opt-in capabilities so a
            // capability-probing client (HeliosProxy) auto-enables only what
            // this server actually supports. libpq tolerates unknown
            // ParameterStatus names, and non-helios clients ignore them, so
            // this is safe to always send (paid once per connection, off the
            // per-query path pg35 measures).
            self.send_parameter_status("helios.copy", "on").await?;
            self.send_parameter_status("helios.pipeline", "on").await?;
            self.send_parameter_status("helios.plan_cache", "on").await?;
            self.send_parameter_status("helios.binary_results", "on").await?;
            self.send_parameter_status("helios.reset_session", "on").await?;
            self.send_parameter_status("helios.fast_autocommit", "off").await?;

            // Shard-node contract §11.1: eight identity & capability ParameterStatus frames
            // in fixed order on every node (sharded and unsharded alike).
            Box::pin(self.send_startup_shard_parameters()).await?;

            // Send backend key data
            // sprinter f4f5d450e816: BackendKeyData carries the backend's pid,
            // and PostgreSQL clients treat it as the same number
            // `pg_backend_pid()` returns. This used to send the OS process id —
            // identical for every connection in this process, which makes the
            // key useless for identifying a backend (and would contradict
            // `pg_backend_pid()` / `pg_stat_activity.pid` now that those are
            // per-connection). Spec R5.1: and `request_cancel` finds the backend by
            // it: a CancelRequest reaches a statement waiting for a table lock.
            let secret_key: i32 = rand::random();
            self.cancel_requested = self.database.arm_session_cancel(self.session_id, secret_key).ok();
            self.send_message(BackendMessage::BackendKeyData {
                process_id: self
                    .database
                    .session_backend_pid(self.session_id)
                    .unwrap_or_else(|_| std::process::id() as i32),
                secret_key,
            })
            .await?;

            // Send ready for query
            self.send_ready_for_query().await?;

            Ok(())
        } else {
            Err(Error::protocol("Expected startup message").into())
        }
    }

    /// PostgreSQL's uniform credential rejection (HDB-001).
    ///
    /// Identical for every password method and for every reason a credential
    /// can fail — wrong password, no stored password, and a name that does not
    /// exist at all. The user name is PostgreSQL's own wording and is echoed
    /// back from the startup packet the client itself sent, so it discloses
    /// nothing the peer did not already know.
    ///
    /// The message is the BARE PostgreSQL text: it goes on the wire verbatim,
    /// with no `Protocol error: ` prefix in front of it.
    /// The credential of the SQL role `username`, when a role of that name may
    /// log in (GitHub #49). The catalog is read for every name, with a role
    /// behind it or not; a read that fails is a name without a role.
    fn role_login_credentials(&self, username: &str) -> Option<super::password_store::ScramCredentials> {
        let role = self.database.storage.catalog().get_role(username).ok().flatten();
        role.as_ref().and_then(super::password_store::role_login_credentials)
    }

    fn password_rejection(username: &str) -> StartupError {
        // PostgreSQL truncates names to NAMEDATALEN-1 (63) characters; doing
        // the same bounds what a client can make the server echo back.
        let shown: String = username.chars().take(63).collect();
        StartupError::InvalidPassword(format!("password authentication failed for user \"{shown}\""))
    }

    /// Read a message from the client with no deadline (`Busy`): the
    /// password / SCRAM exchange (bounded by the caller's authentication
    /// deadline) and the COPY drain loop (a multi-GB `COPY FROM STDIN` on a
    /// slow uplink is executing, not idle).
    async fn read_message(&mut self) -> Result<Option<FrontendMessage>> {
        match self.read_message_deadlined_inner(SessionActivity::Busy, false).await? {
            ReadOutcome::Message(msg) => Ok(Some(msg)),
            // `Busy` + `allow_fused = false` never returns `Expired`, `FastSimpleTxn`, or `FusedBindExecSync`.
            ReadOutcome::FusedBindExecSync(_)
            | ReadOutcome::FusedParseDescSync(_)
            | ReadOutcome::FastSimpleTxn(_)
            | ReadOutcome::FastSimpleGuc { .. }
            | ReadOutcome::FastSimpleGucApplied { .. }
            | ReadOutcome::FastCloseSync(_)
            | ReadOutcome::Eof
            | ReadOutcome::Expired(_) => Ok(None),
        }
    }

    #[inline]
    fn take_wire_slice<'a>(input: &mut &'a [u8], len: usize) -> Option<&'a [u8]> {
        let head = input.get(..len)?;
        *input = input.get(len..)?;
        Some(head)
    }

    #[inline]
    fn take_wire_i16(input: &mut &[u8]) -> Option<i16> {
        let b = Self::take_wire_slice(input, 2)?;
        Some(i16::from_be_bytes([*b.first()?, *b.get(1)?]))
    }

    #[inline]
    fn take_wire_i32(input: &mut &[u8]) -> Option<i32> {
        let b = Self::take_wire_slice(input, 4)?;
        Some(i32::from_be_bytes([*b.first()?, *b.get(1)?, *b.get(2)?, *b.get(3)?]))
    }

    fn try_take_fused_bind_execute_sync(&mut self) -> Option<FusedBindExecSyncData> {
        const EXEC_UNNAMED_ALL_AND_SYNC: &[u8; 15] = b"E\x00\x00\x00\x09\x00\x00\x00\x00\x00S\x00\x00\x00\x04";
        const DESC_PORTAL_EXEC_UNNAMED_AND_SYNC: &[u8; 22] =
            b"D\x00\x00\x00\x06P\x00E\x00\x00\x00\x09\x00\x00\x00\x00\x00S\x00\x00\x00\x04";
        if self.awaiting_sync_after_error
            || !self.authenticated
            || self.terminating.is_some()
            || self.transaction_failed()
            || crate::audit::sink::active().is_some()
        {
            return None;
        }
        let buf = self.buffer.as_ref();
        if buf.first() != Some(&b'B') || buf.get(5) != Some(&0) {
            return None;
        }
        let len_bytes = buf.get(1..5)?;
        let bind_len = i32::from_be_bytes([
            *len_bytes.first()?,
            *len_bytes.get(1)?,
            *len_bytes.get(2)?,
            *len_bytes.get(3)?,
        ]);
        if bind_len < 4 {
            return None;
        }
        let bind_total = 1usize.checked_add(bind_len as usize)?;
        let (total_pipeline_len, include_portal_describe) = if let Some(end) = bind_total
            .checked_add(EXEC_UNNAMED_ALL_AND_SYNC.len())
            .filter(|&end| buf.get(bind_total..end) == Some(EXEC_UNNAMED_ALL_AND_SYNC.as_slice()))
        {
            (end, false)
        } else {
            let end = bind_total
                .checked_add(DESC_PORTAL_EXEC_UNNAMED_AND_SYNC.len())
                .filter(|&end| buf.get(bind_total..end) == Some(DESC_PORTAL_EXEC_UNNAMED_AND_SYNC.as_slice()))?;
            (end, true)
        };
        let bind_body = buf.get(6..bind_total)?;
        let stmt_end = bind_body.iter().position(|&b| b == 0)?;
        let stmt_name = std::str::from_utf8(bind_body.get(..stmt_end)?).ok()?;
        let (statement, exec_meta) = self.prepared_statements.get_stored_meta_and_stmt(stmt_name)?;
        let allow_txn = exec_meta.fast_txn_kind != 0 && !self.implicit_transaction && !self.session_is_read_only();
        if (!exec_meta.is_pure_dml_or_query && !exec_meta.is_fast_show_param && !allow_txn)
            || exec_meta.is_sql_std
            || exec_meta.is_dml_returning
            || exec_meta.is_explain
            || statement.is_catalog != Some(false)
        {
            return None;
        }

        let mut cursor = bind_body.get(stmt_end + 1..)?;
        let num_formats = Self::take_wire_i16(&mut cursor)?;
        if num_formats < 0 {
            return None;
        }
        let num_formats_usize = num_formats as usize;
        let fmt_bytes = Self::take_wire_slice(&mut cursor, num_formats_usize.checked_mul(2)?)?;
        let num_params = Self::take_wire_i16(&mut cursor)?;
        if num_params < 0 {
            return None;
        }
        let param_count = num_params as usize;
        if (exec_meta.is_fast_show_param || exec_meta.fast_txn_kind != 0) && param_count != 0 {
            return None;
        }
        let expected_param_count = if !statement.normalized_params.is_empty() {
            Some(0)
        } else if !statement.param_types.is_empty() {
            Some(statement.param_types.len())
        } else {
            None
        };
        if expected_param_count.is_some_and(|exp| param_count != 0 && param_count != exp) {
            return None;
        }
        if num_formats_usize != 0 && num_formats_usize != 1 && num_formats_usize != param_count {
            return None;
        }

        let params_cursor_start = cursor;
        for _ in 0..param_count {
            let param_len = Self::take_wire_i32(&mut cursor)?;
            if param_len == -1 {
                continue;
            }
            if param_len < 0 {
                return None;
            }
            let _ = Self::take_wire_slice(&mut cursor, param_len as usize)?;
        }
        let num_result_formats = Self::take_wire_i16(&mut cursor)?;
        if num_result_formats < 0 {
            return None;
        }
        let res_fmt_bytes = Self::take_wire_slice(&mut cursor, (num_result_formats as usize).checked_mul(2)?)?;
        if !cursor.is_empty() {
            return None;
        }

        let (default_text_wire_plan, default_binary_wire_plan) = if exec_meta.is_row_returning
            && (exec_meta.single_col_int_kind == 0 || include_portal_describe || res_fmt_bytes.len() > 2)
        {
            let want_text = res_fmt_bytes.is_empty() || res_fmt_bytes == b"\x00\x00" || res_fmt_bytes.len() > 2;
            let want_binary = res_fmt_bytes == b"\x00\x01" || res_fmt_bytes.len() > 2;
            self.prepared_statements
                .get_wire_plans_selective(stmt_name, want_text, want_binary)
        } else {
            (None, None)
        };

        self.prepared_statements.fused_result_formats_scratch.clear();
        for &[b0, b1] in res_fmt_bytes.as_chunks::<2>().0 {
            self.prepared_statements
                .fused_result_formats_scratch
                .push(i16::from_be_bytes([b0, b1]));
        }

        let single_fmt = if num_formats_usize == 1 {
            fmt_bytes
                .first()
                .zip(fmt_bytes.get(1))
                .map(|(&b0, &b1)| i16::from_be_bytes([b0, b1]))
                .unwrap_or(0)
        } else {
            0
        };
        let mut pcur = params_cursor_start;
        let mut decode_error = None;
        let decoded = &mut self.prepared_statements.decoded_params_scratch;
        decoded.clear();
        if param_count > 0 {
            if decoded.capacity() < param_count {
                decoded.reserve(param_count - decoded.len());
            }
            for i in 0..param_count {
                let param_len = Self::take_wire_i32(&mut pcur)?;
                if param_len == -1 {
                    decoded.push(crate::Value::Null);
                    continue;
                }
                let data = Self::take_wire_slice(&mut pcur, param_len as usize)?;
                let format = match num_formats_usize {
                    0 => 0,
                    1 => single_fmt,
                    _ => fmt_bytes
                        .get(i * 2..i * 2 + 2)
                        .and_then(|s| s.first().zip(s.get(1)).map(|(&b0, &b1)| i16::from_be_bytes([b0, b1])))
                        .unwrap_or(0),
                };
                let type_oid = statement.param_types.get(i).copied().unwrap_or(25);
                match super::prepared::decode_parameter(data, format, type_oid) {
                    Ok(val) => decoded.push(val),
                    Err(e) => {
                        decode_error = Some(e);
                        break;
                    }
                }
            }
        }

        bytes::Buf::advance(&mut self.buffer, total_pipeline_len);
        Some(FusedBindExecSyncData {
            statement,
            default_text_wire_plan,
            default_binary_wire_plan,
            exec_meta,
            decode_error,
            include_portal_describe,
        })
    }

    async fn execute_fast_simple_txn(&mut self, is_begin: bool) -> Result<()> {
        if is_begin {
            self.rollback_failed_transaction_for_recovery()?;
            if let Err(e) = self.begin_fast_session_txn() {
                self.send_error_for_query(&e, false).await?;
            } else {
                self.emit_pending_session_notices().await?;
                self.transaction_status = TransactionStatus::InTransaction;
                self.send_command_complete_and_ready("BEGIN").await?;
            }
            return Ok(());
        }
        let commit_res = if crate::storage::replication_wait::sync_wait_active() {
            crate::storage::replication_wait::report_scope(async {
                if let Err(e) = self.commit_fast_session_txn().await {
                    if !self.database.session_in_transaction(self.session_id) {
                        self.transaction_status = TransactionStatus::Idle;
                    }
                    return Err(e);
                }
                self.transaction_status = TransactionStatus::Idle;
                self.send_command_complete_and_ready("COMMIT").await
            })
            .await
        } else {
            match self.commit_fast_session_txn().await {
                Ok(()) => {
                    self.transaction_status = TransactionStatus::Idle;
                    self.send_command_complete_and_ready("COMMIT").await
                }
                Err(e) => {
                    if !self.database.session_in_transaction(self.session_id) {
                        self.transaction_status = TransactionStatus::Idle;
                    }
                    Err(e)
                }
            }
        };
        if let Err(e) = commit_res {
            self.send_error_for_query(&e, false).await?;
        }
        Ok(())
    }

    async fn execute_fast_simple_guc(&mut self, had_close: bool, is_set: bool, sql: String) -> Result<()> {
        let scoped = self.session_handles.as_ref().map(|h| h.1.as_ref());
        if let Some(res) = self
            .database
            .try_fast_plain_session_guc_scoped(self.session_id, scoped, &sql)
        {
            return match res {
                Ok(tag) => self.send_command_complete_and_ready_with_close(tag, had_close).await,
                Err(e) => {
                    if had_close {
                        self.send_message(BackendMessage::CloseComplete).await?;
                    }
                    self.send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                        .await
                }
            };
        }
        match self.database.try_handle_session_guc(self.session_id, &sql) {
            Ok(Some(_)) => {
                self.send_command_complete_and_ready_with_close(if is_set { "SET" } else { "RESET" }, had_close)
                    .await
            }
            Ok(None) => {
                if had_close {
                    self.send_message(BackendMessage::CloseComplete).await?;
                }
                Box::pin(self.handle_single_query_unaudited(&sql)).await
            }
            Err(e) => {
                if had_close {
                    self.send_message(BackendMessage::CloseComplete).await?;
                }
                self.send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                    .await
            }
        }
    }

    #[inline]
    fn can_fast_simple_query(&self) -> bool {
        if self.awaiting_sync_after_error
            || !self.authenticated
            || self.terminating.is_some()
            || crate::audit::sink::active().is_some()
            || self.implicit_transaction
            || self.suppress_ready_for_query
            || self.transaction_status == TransactionStatus::Failed
            || crate::session::scoped::statement_notices_pending()
            || self.session_is_read_only()
        {
            return false;
        }
        #[cfg(feature = "ha-tier1")]
        if crate::standby_posture::is_fenced()
            || crate::standby_posture::is_promoting()
            || crate::standby_posture::placeholder_session_termination(self.database.storage.as_ref()).is_some()
            || crate::replication::ha_state::ha_state().forwarding_disabled()
        {
            return false;
        }
        true
    }

    fn try_take_fast_simple_txn(&mut self) -> Option<bool> {
        if !self.can_fast_simple_query() {
            return None;
        }
        let buf = self.buffer.as_ref();
        if buf.first() != Some(&b'Q') || buf.len() < 9 {
            return None;
        }
        let len_bytes = buf.get(1..5)?;
        let len = i32::from_be_bytes([
            *len_bytes.first()?,
            *len_bytes.get(1)?,
            *len_bytes.get(2)?,
            *len_bytes.get(3)?,
        ]);
        if !(8..=20).contains(&len) {
            return None;
        }
        let total = 1usize.checked_add(len as usize)?;
        let payload = buf.get(5..total)?;
        let text = payload.strip_suffix(b"\0")?;
        if text.contains(&0) {
            return None;
        }
        let mut trimmed = text;
        while let Some((&b, rest)) = trimmed.split_first() {
            if b.is_ascii_whitespace() {
                trimmed = rest;
            } else {
                break;
            }
        }
        while let Some((&b, rest)) = trimmed.split_last() {
            if b.is_ascii_whitespace() {
                trimmed = rest;
            } else {
                break;
            }
        }
        if let Some(stripped) = trimmed.strip_suffix(b";") {
            trimmed = stripped;
            while let Some((&b, rest)) = trimmed.split_last() {
                if b.is_ascii_whitespace() {
                    trimmed = rest;
                } else {
                    break;
                }
            }
        }
        if trimmed.contains(&b';') {
            return None;
        }
        let is_begin = if trimmed.eq_ignore_ascii_case(b"BEGIN") {
            if self.transaction_status != TransactionStatus::Idle {
                return None;
            }
            true
        } else if trimmed.eq_ignore_ascii_case(b"COMMIT") || trimmed.eq_ignore_ascii_case(b"END") {
            if self.transaction_status != TransactionStatus::InTransaction {
                return None;
            }
            false
        } else {
            return None;
        };
        bytes::Buf::advance(&mut self.buffer, total);
        Some(is_begin)
    }

    fn try_take_fused_parse_describe_sync(&mut self) -> Option<FusedParseDescSyncData> {
        const SYNC_FRAME: &[u8; 5] = b"S\x00\x00\x00\x04";
        if self.awaiting_sync_after_error
            || !self.authenticated
            || self.terminating.is_some()
            || self.transaction_failed()
            || self.suppress_ready_for_query
            || crate::session::scoped::statement_notices_pending()
            || crate::audit::sink::active().is_some()
        {
            return None;
        }
        let buf = self.buffer.as_ref();
        let mut offset = 0usize;
        let close_stmt = if buf.first() == Some(&b'C') {
            let len_bytes = buf.get(1..5)?;
            let clen = i32::from_be_bytes([
                *len_bytes.first()?,
                *len_bytes.get(1)?,
                *len_bytes.get(2)?,
                *len_bytes.get(3)?,
            ]);
            if clen < 6 || buf.get(5) != Some(&b'S') {
                return None;
            }
            let ctotal = 1usize.checked_add(clen as usize)?;
            let cname_bytes = buf.get(6..ctotal)?.strip_suffix(b"\0")?;
            if cname_bytes.contains(&0) {
                return None;
            }
            let cname = std::str::from_utf8(cname_bytes).ok()?.to_string();
            offset = ctotal;
            Some(cname)
        } else if buf.first() == Some(&b'P') {
            None
        } else {
            return None;
        };

        let pbuf = buf.get(offset..)?;
        if pbuf.first() != Some(&b'P') {
            return None;
        }
        let plen_bytes = pbuf.get(1..5)?;
        let plen = i32::from_be_bytes([
            *plen_bytes.first()?,
            *plen_bytes.get(1)?,
            *plen_bytes.get(2)?,
            *plen_bytes.get(3)?,
        ]);
        if plen < 4 {
            return None;
        }
        let ptotal = 1usize.checked_add(plen as usize)?;
        let mut pcur = pbuf.get(5..ptotal)?;
        let stmt_end = pcur.iter().position(|&b| b == 0)?;
        let stmt_slice = pcur.get(..stmt_end)?;
        let statement_name = std::str::from_utf8(stmt_slice).ok()?.to_string();
        pcur = pcur.get(stmt_end + 1..)?;
        let q_end = pcur.iter().position(|&b| b == 0)?;
        let query = std::str::from_utf8(pcur.get(..q_end)?).ok()?.to_string();
        pcur = pcur.get(q_end + 1..)?;
        let num_params = Self::take_wire_i16(&mut pcur)?;
        if num_params < 0 {
            return None;
        }
        let expected_oid_bytes = (num_params as usize).checked_mul(4)?;
        if pcur.len() != expected_oid_bytes {
            return None;
        }
        let mut param_types = Vec::with_capacity(num_params as usize);
        for _ in 0..num_params {
            param_types.push(Self::take_wire_i32(&mut pcur)?);
        }
        offset = offset.checked_add(ptotal)?;

        let dbuf = buf.get(offset..)?;
        if dbuf.first() != Some(&b'D') {
            return None;
        }
        let dlen_bytes = dbuf.get(1..5)?;
        let dlen = i32::from_be_bytes([
            *dlen_bytes.first()?,
            *dlen_bytes.get(1)?,
            *dlen_bytes.get(2)?,
            *dlen_bytes.get(3)?,
        ]);
        if dlen < 6 || dbuf.get(5) != Some(&b'S') {
            return None;
        }
        let dtotal = 1usize.checked_add(dlen as usize)?;
        let dname_bytes = dbuf.get(6..dtotal)?.strip_suffix(b"\0")?;
        if dname_bytes != stmt_slice {
            return None;
        }
        offset = offset.checked_add(dtotal)?;

        let sync_end = offset.checked_add(SYNC_FRAME.len())?;
        if buf.get(offset..sync_end)? != SYNC_FRAME {
            return None;
        }
        bytes::Buf::advance(&mut self.buffer, sync_end);
        Some(FusedParseDescSyncData {
            close_stmt,
            statement_name,
            query,
            param_types,
        })
    }

    fn try_take_fast_close_sync(&mut self) -> Option<String> {
        const SYNC_FRAME: &[u8; 5] = b"S\x00\x00\x00\x04";
        if !self.can_fast_simple_query() {
            return None;
        }
        let buf = self.buffer.as_ref();
        if buf.first() != Some(&b'C') || buf.len() < 12 {
            return None;
        }
        let len_bytes = buf.get(1..5)?;
        let clen = i32::from_be_bytes([
            *len_bytes.first()?,
            *len_bytes.get(1)?,
            *len_bytes.get(2)?,
            *len_bytes.get(3)?,
        ]);
        if clen < 6 || buf.get(5) != Some(&b'S') {
            return None;
        }
        let ctotal = 1usize.checked_add(clen as usize)?;
        let sync_end = ctotal.checked_add(SYNC_FRAME.len())?;
        if buf.get(ctotal..sync_end)? != SYNC_FRAME {
            return None;
        }
        let cname_bytes = buf.get(6..ctotal)?.strip_suffix(b"\0")?;
        if cname_bytes.contains(&0) {
            return None;
        }
        let cname = std::str::from_utf8(cname_bytes).ok()?.to_string();
        bytes::Buf::advance(&mut self.buffer, sync_end);
        Some(cname)
    }

    fn try_take_fast_simple_guc(&mut self) -> Option<ReadOutcome> {
        if !self.can_fast_simple_query() {
            return None;
        }
        let buf = self.buffer.as_ref();
        let mut offset = 0usize;
        let close_stmt = if buf.first() == Some(&b'C') {
            let len_bytes = buf.get(1..5)?;
            let clen = i32::from_be_bytes([
                *len_bytes.first()?,
                *len_bytes.get(1)?,
                *len_bytes.get(2)?,
                *len_bytes.get(3)?,
            ]);
            if clen < 6 || buf.get(5) != Some(&b'S') {
                return None;
            }
            let ctotal = 1usize.checked_add(clen as usize)?;
            let cname_bytes = buf.get(6..ctotal)?.strip_suffix(b"\0")?;
            if cname_bytes.contains(&0) {
                return None;
            }
            let cname = std::str::from_utf8(cname_bytes).ok()?.to_string();
            offset = ctotal;
            Some(cname)
        } else {
            None
        };
        let qbuf = buf.get(offset..)?;
        if qbuf.first() != Some(&b'Q') || qbuf.len() < 11 {
            return None;
        }
        let len_bytes = qbuf.get(1..5)?;
        let len = i32::from_be_bytes([
            *len_bytes.first()?,
            *len_bytes.get(1)?,
            *len_bytes.get(2)?,
            *len_bytes.get(3)?,
        ]);
        if !(10..=128).contains(&len) {
            return None;
        }
        let qtotal = 1usize.checked_add(len as usize)?;
        let payload = qbuf.get(5..qtotal)?;
        let text_bytes = payload.strip_suffix(b"\0")?;
        if text_bytes.contains(&0) {
            return None;
        }
        let raw_str = std::str::from_utf8(text_bytes).ok()?;
        let trimmed = raw_str.trim().trim_end_matches(';').trim();
        if trimmed.contains(';') || trimmed.contains("--") || trimmed.contains("/*") {
            return None;
        }
        let advance_len = offset.checked_add(qtotal)?;
        if matches!(trimmed.as_bytes().first().copied(), Some(b'S' | b's' | b'R' | b'r')) {
            let scoped = self.session_handles.as_ref().map(|h| h.1.as_ref());
            match self
                .database
                .try_fast_plain_session_guc_scoped(self.session_id, scoped, trimmed)
            {
                Some(Ok(tag)) => {
                    bytes::Buf::advance(&mut self.buffer, advance_len);
                    return Some(ReadOutcome::FastSimpleGucApplied { close_stmt, tag });
                }
                Some(Err(_)) => return None,
                None => {}
            }
        }
        let is_set = if starts_with_icase(trimmed, "SET ") {
            if starts_with_icase(trimmed, "SET TRANSACTION")
                || starts_with_icase(trimmed, "SET SESSION")
                || starts_with_icase(trimmed, "SET ROLE")
                || starts_with_icase(trimmed, "SET LOCAL")
                || EmbeddedDatabase::is_branch_binding_statement(trimmed)
                || EmbeddedDatabase::readonly_durable_commit_error(trimmed).is_some()
                || !matches!(EmbeddedDatabase::parse_synchronous_commit_statement(trimmed), Ok(None))
                || !matches!(EmbeddedDatabase::parse_result_cache_statement(trimmed), Ok(None))
                || !matches!(
                    EmbeddedDatabase::parse_helios_fast_autocommit_statement(trimmed),
                    Ok(None)
                )
                || EmbeddedDatabase::is_search_path_statement(trimmed)
                || EmbeddedDatabase::is_session_isolation_guc_statement(trimmed)
            {
                return None;
            }
            true
        } else if starts_with_icase(trimmed, "RESET ") {
            let tail = trimmed.get(6..).unwrap_or("").trim();
            let tail_clean = tail.trim_end_matches(';').trim();
            if starts_with_icase(trimmed, "RESET ALL")
                || starts_with_icase(trimmed, "RESET ROLE")
                || starts_with_icase(trimmed, "RESET SESSION")
                || tail_clean.eq_ignore_ascii_case("synchronous_commit")
                || tail_clean.eq_ignore_ascii_case("result_cache")
                || tail_clean.eq_ignore_ascii_case("durable_commit")
                || tail_clean.eq_ignore_ascii_case("helios.fast_autocommit")
                || EmbeddedDatabase::is_branch_binding_statement(trimmed)
                || crate::sql::Parser::is_reset_branch(trimmed)
                || EmbeddedDatabase::is_search_path_statement(trimmed)
                || EmbeddedDatabase::is_session_isolation_guc_statement(trimmed)
            {
                return None;
            }
            false
        } else {
            return None;
        };
        if !EmbeddedDatabase::is_session_guc_statement(trimmed)
            || super::wire_format::is_wire_format_guc_statement(trimmed)
            || EmbeddedDatabase::is_application_name_statement(trimmed)
            || EmbeddedDatabase::is_timeout_guc_statement(trimmed)
            || Self::readonly_shard_param_set_error(trimmed).is_some()
        {
            return None;
        }
        let sql = trimmed.to_string();
        bytes::Buf::advance(&mut self.buffer, advance_len);
        Some(ReadOutcome::FastSimpleGuc {
            close_stmt,
            is_set,
            sql,
        })
    }

    fn parse_next_read_outcome(&mut self, allow_fused: bool) -> Result<Option<ReadOutcome>> {
        if allow_fused {
            if let Some(fused) = self.try_take_fused_bind_execute_sync() {
                return Ok(Some(ReadOutcome::FusedBindExecSync(fused)));
            }
            if let Some(fused) = self.try_take_fused_parse_describe_sync() {
                return Ok(Some(ReadOutcome::FusedParseDescSync(fused)));
            }
            if let Some(stmt_name) = self.try_take_fast_close_sync() {
                return Ok(Some(ReadOutcome::FastCloseSync(stmt_name)));
            }
            if let Some(is_begin) = self.try_take_fast_simple_txn() {
                return Ok(Some(ReadOutcome::FastSimpleTxn(is_begin)));
            }
            if let Some(guc) = self.try_take_fast_simple_guc() {
                return Ok(Some(guc));
            }
        }
        if let Some(msg) = FrontendMessage::parse(&mut self.buffer)? {
            return Ok(Some(ReadOutcome::Message(msg)));
        }
        Ok(None)
    }

    async fn read_message_deadlined(&mut self, activity: SessionActivity) -> Result<ReadOutcome> {
        self.read_message_deadlined_inner(activity, true).await
    }

    /// GH#28: read the next frontend message, bounding ONLY the wait for its
    /// first byte by the idle deadline for `activity`.
    ///
    /// The deadline wraps ONE `stream.read()` and is armed only while nothing
    /// of the next message has arrived (empty buffer). The FIRST byte
    /// disarms it: PostgreSQL's idle timers measure the wait for a NEW
    /// command and stop the moment one starts arriving, so a `Query` split
    /// across TCP segments on a slow uplink, or a large `Bind`, is a client
    /// talking — never an idle session. `WouldBlock` does not disarm.
    ///
    /// Cancellation safety: `AsyncReadExt::read` is cancel-safe (no bytes are
    /// consumed when its future is dropped) and the future is recreated
    /// under `timeout_at` on every iteration — never a long-lived read
    /// `select!`ed against a timer. With the shipped defaults (`idle_* = 0`)
    /// no deadline is armed and the path is the bare `stream.read().await`.
    // SAFETY: temp_buf[..n] slice is bounded by n from stream.read() which is <= temp_buf.len().
    #[allow(clippy::indexing_slicing)]
    async fn read_message_deadlined_inner(
        &mut self,
        activity: SessionActivity,
        allow_fused: bool,
    ) -> Result<ReadOutcome> {
        // Try to parse existing buffer first
        if !self.buffer.is_empty() {
            tracing::trace!("read_message: Checking buffer, len={}", self.buffer.len());
            if let Some(outcome) = self.parse_next_read_outcome(allow_fused)? {
                tracing::trace!("read_message: Parsed message from existing buffer");
                return Ok(outcome);
            }
        }

        // Armed ONLY while nothing of the next message has arrived. A
        // non-empty buffer means a partial message is in flight. Carries the
        // TIMER being armed (c2) so expiry can name the budget that ran out.
        let mut deadline = if self.buffer.is_empty() {
            self.effective_armed_timer(activity)
                .map(|(timer, d)| (timer, tokio::time::Instant::now() + d))
        } else {
            None
        };

        // Read more data directly into self.buffer without temporary Vec allocation.
        loop {
            tracing::trace!("read_message: Attempting to read from stream");
            self.buffer.reserve(4096);
            let read = match deadline {
                Some((timer, at)) => {
                    match tokio::time::timeout_at(at, self.stream.read_into_buf(&mut self.buffer)).await {
                        Ok(read) => read,
                        Err(_elapsed) => {
                            tracing::debug!("read_message: {:?} deadline expired while {:?}", timer, activity);
                            return Ok(ReadOutcome::Expired(timer));
                        }
                    }
                }
                None => self.stream.read_into_buf(&mut self.buffer).await,
            };
            match read {
                Ok(0) => {
                    tracing::debug!("read_message: EOF received (0 bytes)");
                    return Ok(ReadOutcome::Eof); // EOF
                }
                Ok(n) => {
                    tracing::trace!("read_message: Read {} bytes", n);
                    // FIRST BYTE DISARMS: the client is talking.
                    deadline = None;
                    if let Some(outcome) = self.parse_next_read_outcome(allow_fused)? {
                        tracing::trace!("read_message: Successfully parsed message after read");
                        return Ok(outcome);
                    }
                    tracing::trace!("read_message: Insufficient data for complete message, continuing");
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    tracing::trace!("read_message: WouldBlock, sleeping 10ms");
                    tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
                }
                Err(e) => {
                    tracing::error!("read_message: Read error: {}", e);
                    return Err(Error::network(format!("Read error: {}", e)));
                }
            }
        }
    }

    /// Handle a frontend message.
    ///
    /// `pub(super)` so the wire conformance tests can drive an exact
    /// Parse/Bind/Execute/Sync pipeline through the same dispatch the main
    /// loop uses (the loop is just `read_message` → `handle_message`).
    pub(super) async fn handle_message(&mut self, msg: FrontendMessage) -> Result<()> {
        if self.authenticated {
            match msg {
                FrontendMessage::Query { query } => {
                    if crate::audit::sink::active().is_none()
                        && !self.implicit_transaction
                        && self.transaction_status != TransactionStatus::Failed
                        && !self.session_is_read_only()
                    {
                        let trimmed = pg_skip_leading_comments(&query).trim().trim_end_matches(';').trim_end();
                        if !trimmed.contains(';') {
                            if self.transaction_status == TransactionStatus::Idle
                                && trimmed.eq_ignore_ascii_case("BEGIN")
                            {
                                self.rollback_failed_transaction_for_recovery()?;
                                if let Err(e) = self.begin_fast_session_txn() {
                                    return self.send_error_for_query(&e, false).await;
                                }
                                self.emit_pending_session_notices().await?;
                                self.transaction_status = TransactionStatus::InTransaction;
                                return self.send_command_complete_and_ready("BEGIN").await;
                            }
                            if self.transaction_status == TransactionStatus::InTransaction
                                && (trimmed.eq_ignore_ascii_case("COMMIT") || trimmed.eq_ignore_ascii_case("END"))
                            {
                                let commit_res = if crate::storage::replication_wait::sync_wait_active() {
                                    crate::storage::replication_wait::report_scope(async {
                                        if let Err(e) = self.commit_fast_session_txn().await {
                                            if !self.database.session_in_transaction(self.session_id) {
                                                self.transaction_status = TransactionStatus::Idle;
                                            }
                                            return Err(e);
                                        }
                                        self.transaction_status = TransactionStatus::Idle;
                                        self.send_command_complete_and_ready("COMMIT").await
                                    })
                                    .await
                                } else {
                                    if let Err(e) = self.commit_fast_session_txn().await {
                                        if !self.database.session_in_transaction(self.session_id) {
                                            self.transaction_status = TransactionStatus::Idle;
                                        }
                                        return Err(e);
                                    }
                                    self.transaction_status = TransactionStatus::Idle;
                                    self.send_command_complete_and_ready("COMMIT").await
                                };
                                return commit_res;
                            }
                        }
                    }
                    return Box::pin(self.handle_message_inner(FrontendMessage::Query { query })).await;
                }
                FrontendMessage::Bind {
                    portal_name,
                    statement_name,
                    param_formats,
                    params,
                    result_formats,
                } => {
                    return self
                        .handle_bind_extended(portal_name, statement_name, param_formats, params, result_formats)
                        .await;
                }
                FrontendMessage::Sync => {
                    return self.send_ready_for_query().await;
                }
                FrontendMessage::Flush => {
                    return self.flush().await;
                }
                FrontendMessage::Close { target, name } => {
                    return self.handle_close(target, name).await;
                }
                FrontendMessage::Terminate => {
                    return Ok(());
                }
                other => return Box::pin(self.handle_message_inner(other)).await,
            }
        }
        Box::pin(self.handle_message_inner(msg)).await
    }

    async fn handle_message_inner(&mut self, msg: FrontendMessage) -> Result<()> {
        if !self.authenticated && !matches!(msg, FrontendMessage::PasswordMessage { .. }) {
            return Err(Error::authentication("Not authenticated"));
        }

        match msg {
            FrontendMessage::Query { query } => {
                self.handle_query(&query).await?;
            }
            FrontendMessage::Parse {
                statement_name,
                query,
                param_types,
            } => {
                self.handle_parse_extended(statement_name, query, param_types).await?;
            }
            FrontendMessage::Bind {
                portal_name,
                statement_name,
                param_formats,
                params,
                result_formats,
            } => {
                self.handle_bind_extended(portal_name, statement_name, param_formats, params, result_formats)
                    .await?;
            }
            FrontendMessage::Execute { portal_name, max_rows } => {
                self.handle_execute_audited(portal_name, max_rows).await?;
            }
            FrontendMessage::Describe { target, name } => {
                self.handle_describe_extended(target, name).await?;
            }
            FrontendMessage::Close { target, name } => {
                self.handle_close(target, name).await?;
            }
            FrontendMessage::Sync => {
                self.send_ready_for_query().await?;
            }
            FrontendMessage::Flush => {
                // Flush tells the server to push any buffered response
                // bytes to the network now — without ending the
                // implicit extended-protocol transaction (that's what
                // Sync does) and without sending ReadyForQuery. Every
                // pipelined driver (postgres-js, pg, npgsql, etc.)
                // emits Parse+Bind+[Describe+]Execute+Flush and waits
                // for the ParseComplete / BindComplete / DataRows /
                // CommandComplete to arrive before sending Sync.
                self.flush().await?;
            }
            FrontendMessage::Terminate => {
                return Ok(());
            }
            _ => {
                tracing::warn!("Unhandled message type: {:?}", msg);
            }
        }

        Ok(())
    }

    /// Handle simple query protocol — dispatches one or more `;`-separated
    /// statements within a single `Q` message, per the PostgreSQL wire
    /// spec. Each statement produces its own response messages
    /// (CommandComplete / RowDescription+DataRow / etc.); a **single**
    /// ReadyForQuery terminates the whole batch.
    async fn handle_query(&mut self, query: &str) -> Result<()> {
        if !query.as_bytes().contains(&b';') {
            return self.handle_single_query(query).await;
        }
        let statements = pg_split_sql_respecting_quotes(query);
        if statements.len() <= 1 {
            return self.handle_single_query(query).await;
        }

        // Multi-statement simple query. A `Q` message carrying several
        // statements has two properties in PostgreSQL that this loop must
        // reproduce (protocol-flow, "Multiple Statements in a Simple Query"):
        //
        //   1. the whole message runs as ONE implicit transaction block unless
        //      it contains explicit transaction control of its own, so a
        //      failure anywhere undoes every statement before it; and
        //   2. the first error ABANDONS the rest of the message.
        //
        // Neither held before HDB-004: every statement autocommitted, and the
        // loop stopped only on `Err` — so every path that answers its own
        // error inline (`send_error(…)` then `return Ok(())`: all the COPY
        // error paths, the `SET` arms, …) let the batch run on. A statement
        // that reported its own error is detected through
        // `statement_error_reported`, which `send_error_message` sets.
        //
        // Every inner ReadyForQuery is suppressed, the LAST statement's
        // included: the single trailing one is emitted here (or, for a failed
        // batch, by `dispatch_message`'s `send_error_for_query`, which clears
        // the flag itself).
        self.statement_error_reported = false;
        self.suppress_ready_for_query = true;
        let mut outcome: Result<()> = Ok(());
        for stmt in &statements {
            if let Err(e) = self.open_implicit_block_if_needed(stmt).await {
                self.abort_implicit_block();
                outcome = Err(e);
                break;
            }
            match self.handle_single_query(stmt).await {
                Ok(()) if !self.statement_error_reported => {}
                // The statement already put its ErrorResponse on the wire; the
                // batch owes the client nothing but the trailing ReadyForQuery.
                Ok(()) => {
                    self.abort_implicit_block();
                    break;
                }
                Err(e) => {
                    self.abort_implicit_block();
                    outcome = Err(e);
                    break;
                }
            }
        }
        if outcome.is_ok() && !self.statement_error_reported {
            outcome = self.close_implicit_block();
        }
        self.suppress_ready_for_query = false;
        match outcome {
            // `dispatch_message` renders this as ErrorResponse + ReadyForQuery.
            Err(e) => Err(e),
            Ok(()) => self.send_ready_for_query().await,
        }
    }

    /// HDB-004: open the batch-owned implicit transaction block in front of
    /// `stmt`, if the batch does not already have one and the session is not
    /// already inside an explicit transaction.
    ///
    /// A leading `BEGIN` is skipped on purpose: it opens its own explicit
    /// block, and pre-opening an implicit one in front of it would turn the
    /// client's BEGIN into a "there is already a transaction in progress"
    /// warning.
    ///
    /// The block is also opened LAZILY — in front of the first statement that
    /// [`statement_can_write_data`], not in front of the first statement full
    /// stop. A block opened for `SELECT 1; SELECT 2` would clear the result
    /// cache, raise the process-wide `session_txn_count` that gates other
    /// sessions' autocommit fast paths, and, for a SERIALIZABLE session under
    /// `storage.serializable_policy = "error"`, fail the read-only batch
    /// outright — all to protect statements that cannot write. Once the block
    /// is open it stays open for the rest of the message.
    async fn open_implicit_block_if_needed(&mut self, stmt: &str) -> Result<()> {
        let trimmed = stmt.trim();
        if self.implicit_transaction
            || self.transaction_status != TransactionStatus::Idle
            || trimmed.is_empty()
            || classify_transaction_control(trimmed) == Some(TxnControl::Begin)
            || !statement_can_write_data(trimmed)
            || self.database.session_in_transaction(self.session_id)
        {
            return Ok(());
        }
        self.database.begin_transaction_for_session(self.session_id)?;
        self.implicit_transaction = true;
        // BEGIN can queue a session notice (the SERIALIZABLE "warn" policy
        // says so in every other path). The engine cannot write to the wire, so
        // an undrained notice would reach the server log and nobody else.
        self.emit_pending_session_notices().await?;
        Ok(())
    }

    /// HDB-004: discard the implicit block after a failed statement.
    ///
    /// Deliberately never touches `transaction_status`: an error inside an
    /// EXPLICIT block that the same batch opened has already moved it to
    /// `Failed` through `mark_transaction_failed_after_error`, and the client
    /// must see `E` in ReadyForQuery and issue its own ROLLBACK, exactly as
    /// PostgreSQL requires.
    fn abort_implicit_block(&mut self) {
        if !self.implicit_transaction {
            return;
        }
        self.implicit_transaction = false;
        if self.database.session_in_transaction(self.session_id) {
            if let Err(e) = self.database.rollback_transaction_for_session(self.session_id) {
                tracing::warn!("rolling back the implicit transaction block failed: {e}");
            }
        }
    }

    /// HDB-004: commit the implicit block at the end of a batch in which every
    /// statement succeeded. A failing commit rolls the block back and is
    /// returned to the caller, which renders it as the batch's single
    /// ErrorResponse (`transaction_status` is `Idle`, so ReadyForQuery reports
    /// `I`).
    fn close_implicit_block(&mut self) -> Result<()> {
        if !self.implicit_transaction {
            return Ok(());
        }
        self.implicit_transaction = false;
        if let Err(e) = self.database.commit_transaction_for_session(self.session_id) {
            if self.database.session_in_transaction(self.session_id) {
                if let Err(rollback) = self.database.rollback_transaction_for_session(self.session_id) {
                    tracing::warn!("rolling back after a failed implicit-block commit failed: {rollback}");
                }
            }
            return Err(e);
        }
        // Spec P2.1: the batch committed, but its standbys did not confirm it
        // (`sync_timeout_action = "fail"`): the batch's error, not a rollback.
        if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
            return Err(Error::transaction(unconfirmed));
        }
        Ok(())
    }

    /// Called before simple-query interception and extended Execute. The
    /// sticky CLI guard cannot be bypassed by a read-only/role toggle or cache hit.
    ///
    /// Two gates, in this order:
    /// 1. the statement's SHAPE ([`guarded_standby_statement_allowed`]): a
    ///    write or an unknown utility statement is SQLSTATE 25006 in every
    ///    posture — a standby never routes or accepts a write;
    /// 2. spec P1.3, the standby's POSTURE (`crate::standby_posture`):
    ///    while the standby is not ready, a statement that reads user data
    ///    ([`standby_statement_reads_data`]) is SQLSTATE 55000 `standby is not
    ///    ready: …`. The readiness and status functions, `SET` / `SHOW`,
    ///    transaction control, relation-free `SELECT`s and the system views
    ///    stay answered, so a proxy can always ask why. A session served by
    ///    the placeholder of a standby whose store has since been attached is
    ///    told to reconnect (FATAL 57P01): its next connection reaches the
    ///    store.
    pub(super) async fn reject_guarded_standby_statement(&mut self, query: &str, extended: bool) -> Result<bool> {
        #[cfg(not(feature = "ha-tier1"))]
        {
            let _ = (query, extended);
            Ok(false)
        }
        #[cfg(feature = "ha-tier1")]
        {
            // Spec P5.1 §3.2 step 5: a primary a promoted standby fenced (one
            // atomic load on every other node). A session opened before the
            // fence is terminated at its next statement — FATAL 57P01, the
            // code a proxy reconnects on — so no client keeps believing it
            // talks to the primary; one opened after it is served reads, and
            // its writes are refused 25006 before the engine (whose fenced
            // write gate is the backstop).
            if crate::standby_posture::is_fenced() {
                let Some(fence) = crate::standby_posture::fence_status() else {
                    return Ok(false);
                };
                if !self.admitted_after_fence {
                    let message = fence.termination();
                    let budget = self.teardown_write_budget();
                    let _ = tokio::time::timeout(budget, async {
                        let _ = self
                            .send_error_message(
                                "FATAL",
                                crate::network::protocol::sqlstate::ADMIN_SHUTDOWN,
                                &message,
                                None,
                                None,
                            )
                            .await;
                        let _ = self.flush().await;
                    })
                    .await;
                    return Err(Error::network(message));
                }
                // Spec R3b (Sprinter bbba90ddfc61): a switchover is demoting
                // this fenced primary; its store is off the listeners, which
                // serve the empty placeholder until the standby's store is
                // attached. The placeholder holds no data: a data read is
                // refused (55000) instead of answered from nothing.
                if crate::standby_posture::is_demoting()
                    && crate::standby_posture::is_placeholder(self.database.storage.as_ref())
                {
                    let registry = std::sync::Arc::clone(&self.database.function_registry);
                    if standby_statement_reads_data(query, |name| registry.get_function(name).is_some()) {
                        self.send_standby_refusal(
                            extended,
                            crate::network::protocol::sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE,
                            &format!(
                                "{}: demoting (a SWITCHOVER is turning this primary into a standby of the new \
                                 primary)",
                                crate::error::STANDBY_NOT_READY
                            ),
                            Some(
                                "Writes go to the new primary; this node serves reads again once it streams from it \
                                 (GET /ready reports when)."
                                    .into(),
                            ),
                        )
                        .await?;
                        return Ok(true);
                    }
                }
                if !guarded_standby_statement_allowed(query) {
                    self.send_standby_refusal(
                        extended,
                        "25006",
                        &fence.write_refusal(),
                        Some(
                            "This primary was superseded by a promoted standby: connect to the new primary for \
                             writes."
                                .into(),
                        ),
                    )
                    .await?;
                    return Ok(true);
                }
                return Ok(false);
            }
            // Spec P5.2 §3, §8.H: a session served by the empty placeholder
            // of a standby that was promoted — nothing guards a standby
            // session any more — is told to reconnect (FATAL 57P01): its next
            // connection reaches the primary's store, and the placeholder
            // answers no statement of a primary. While the promotion runs it
            // is a not-ready standby's session instead (below).
            if let Some(message) =
                crate::standby_posture::placeholder_session_termination(self.database.storage.as_ref())
            {
                self.owe_termination(message.clone());
                self.send_owed_termination().await;
                return Err(Error::network(message));
            }
            if !crate::replication::ha_state::ha_state().forwarding_disabled() {
                return Ok(false);
            }
            if !guarded_standby_statement_allowed(query) {
                self.send_standby_refusal(
                    extended,
                    "25006",
                    "statement is not permitted on a history-guarded standby",
                    Some("Connect directly to the primary for writes and unsupported utility statements.".into()),
                )
                .await?;
                return Ok(true);
            }
            let Some(posture) = crate::standby_posture::standby() else {
                return Ok(false);
            };
            // The per-statement check never touches the store's cursor.
            let (ready, store_attached) = posture.readiness();
            let on_store = self.database.is_physical_standby();
            // Spec P5.2 §8.H: while a promotion runs, the store is off the
            // listeners and a placeholder session is NOT told to reconnect
            // (it would reach the placeholder again): it is answered as a
            // standby that is not ready, and its termination is pushed once
            // the node serves as the primary.
            if store_attached && !on_store && !crate::standby_posture::is_promoting() {
                let message = "terminating connection: this standby's data store is now attached; reconnect";
                let budget = self.teardown_write_budget();
                let _ = tokio::time::timeout(budget, async {
                    let _ = self
                        .send_error_message(
                            "FATAL",
                            crate::network::protocol::sqlstate::ADMIN_SHUTDOWN,
                            message,
                            None,
                            None,
                        )
                        .await;
                    let _ = self.flush().await;
                })
                .await;
                return Err(Error::network(message));
            }
            if ready && on_store {
                return Ok(false);
            }
            let registry = std::sync::Arc::clone(&self.database.function_registry);
            if !standby_statement_reads_data(query, |name| registry.get_function(name).is_some()) {
                return Ok(false);
            }
            let mut snapshot = posture.snapshot();
            snapshot.store_attached &= on_store;
            // Spec P5.2 §3 step 1, §8.H: a standby being promoted says so —
            // to the sessions of its store and of the placeholder alike.
            let refusal =
                crate::standby_posture::promoting_not_ready_message().unwrap_or_else(|| snapshot.not_ready_message());
            self.send_standby_refusal(
                extended,
                crate::network::protocol::sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE,
                &refusal,
                Some(
                    "The standby serves data reads once it is streaming from its primary; \
                     SELECT heliosdb_require_ready() or GET /ready reports when."
                        .into(),
                ),
            )
            .await?;
            Ok(true)
        }
    }

    /// One standby refusal as an ERROR statement response: in an aborted
    /// block the block's own 25P02; on the extended protocol the error now
    /// and ReadyForQuery at Sync; on the simple protocol the error and
    /// ReadyForQuery.
    #[cfg(feature = "ha-tier1")]
    async fn send_standby_refusal(
        &mut self,
        extended: bool,
        code: &str,
        message: &str,
        hint: Option<String>,
    ) -> Result<()> {
        if self.transaction_status == TransactionStatus::Failed {
            if extended {
                self.send_extended_failed_transaction_error().await
            } else {
                self.send_failed_transaction_error().await
            }
        } else if extended {
            self.mark_transaction_failed_after_error();
            self.suppress_ready_for_query = false;
            self.awaiting_sync_after_error = true;
            self.send_error_message("ERROR", code, message, None, hint).await?;
            // Extended recovery belongs to Sync; never send ReadyForQuery here.
            self.flush().await
        } else {
            self.send_error("ERROR", code, message, None, hint).await
        }
    }

    /// Spec P5.2 §2: `SELECT pg_promote(wait, wait_seconds)`, answered by
    /// this session rather than the evaluator: the promotion REOPENS the
    /// standby's store, so the session first lets go of it (its database,
    /// its catalog, its session state) — which only the session can do. One
    /// row, one `boolean` column (`pg_promote`, or the alias): `t` once the
    /// node serves as the primary (`wait = true`) or once the promotion was
    /// started (`wait = false`), `f` when `wait_seconds` ran out while it
    /// still runs (it goes on). Every refusal before the promotion started
    /// is SQLSTATE 55000 naming why (22023 for an argument out of range);
    /// nothing of the session changes then. Once a promotion started, the
    /// session ends with FATAL 57P01 after this answer: its startup told the
    /// client `in_hot_standby = on`, which is no longer true. `extended`
    /// carries the portal's result formats (the extended protocol: no
    /// RowDescription here, Describe sent it; ReadyForQuery at Sync).
    pub(super) async fn answer_pg_promote(
        &mut self,
        call: std::result::Result<PgPromoteCall, String>,
        extended: Option<&[i16]>,
    ) -> Result<()> {
        if self.transaction_status == TransactionStatus::Failed {
            return if extended.is_some() {
                self.send_extended_failed_transaction_error().await
            } else {
                self.send_failed_transaction_error().await
            };
        }
        // Promoting this node is an administrator's act (`crate::admin`).
        let denied = self.admin_denial("pg_promote()");
        let (column, answer) = match call {
            Ok(call) if denied.is_some() => (
                call.column,
                Err(PgPromoteRefusal {
                    code: crate::network::protocol::sqlstate::INSUFFICIENT_PRIVILEGE,
                    message: denied.unwrap_or_default(),
                    hint: None,
                }),
            ),
            Ok(call) => {
                let column = call.column.clone();
                (column, self.run_pg_promote(&call).await)
            }
            Err(usage) => (
                "pg_promote".to_string(),
                Err(PgPromoteRefusal {
                    code: crate::network::protocol::sqlstate::INVALID_PARAMETER_VALUE,
                    message: usage,
                    hint: Some(PG_PROMOTE_USAGE.to_string()),
                }),
            ),
        };
        match answer {
            Ok(promoted) => {
                let schema = Schema::new(vec![crate::Column::new(column, crate::DataType::Boolean)]);
                let rows = vec![Tuple::new(vec![Value::Boolean(promoted)])];
                match extended {
                    None => {
                        self.send_query_result(&schema, &rows).await?;
                        self.send_ready_for_query().await
                    }
                    Some(formats) => {
                        let plan = super::codec::wire_plan(&schema, formats);
                        self.send_data_rows_with_formats(&rows, &plan).await?;
                        self.send_command_complete("SELECT 1").await?;
                        self.flush().await
                    }
                }
            }
            Err(refusal) => {
                if extended.is_some() {
                    self.mark_transaction_failed_after_error();
                    self.suppress_ready_for_query = false;
                    self.awaiting_sync_after_error = true;
                    self.send_error_message("ERROR", refusal.code, &refusal.message, None, refusal.hint)
                        .await?;
                    self.flush().await
                } else {
                    self.send_error("ERROR", refusal.code, &refusal.message, None, refusal.hint)
                        .await
                }
            }
        }
    }

    /// Spec R3b (Sprinter bbba90ddfc61): `SWITCHOVER TO '<target>'` and
    /// `SWITCHOVER CHECK [TO] '<target>'`, answered by this session on the
    /// PRIMARY (`crate::replication::promote::switchover`): the target is
    /// promoted online and this primary demoted in-process into its standby,
    /// which REOPENS the store — so, like `pg_promote`, the session lets go of
    /// it first, which only the session can do. `CHECK` answers one row per
    /// check (`check`, `ok`, `detail`) and changes nothing. `TO` answers one
    /// row (`new_primary`, `epoch`, `final_sequence`, `this_node`) once this
    /// node is the new primary's standby; every refusal before the target
    /// accepted is SQLSTATE 55000 naming why, with nothing changed. Once the
    /// target accepted, the session ends with FATAL 57P01 after its answer
    /// (its startup described a primary). Both forms need an admin session
    /// ([`Self::switchover_privilege`]), SQLSTATE 42501 otherwise.
    pub(super) async fn answer_switchover(
        &mut self,
        statement: std::result::Result<SwitchoverStatement, String>,
    ) -> Result<()> {
        use crate::network::protocol::sqlstate;
        if self.transaction_status == TransactionStatus::Failed {
            return self.send_failed_transaction_error().await;
        }
        match statement {
            Err(usage) => {
                self.send_error(
                    "ERROR",
                    sqlstate::SYNTAX_ERROR,
                    &usage,
                    None,
                    Some(SWITCHOVER_USAGE.to_string()),
                )
                .await
            }
            Ok(_) if self.switchover_privilege().is_err() => {
                let message = self.switchover_privilege().err().unwrap_or_default();
                self.send_error("ERROR", sqlstate::INSUFFICIENT_PRIVILEGE, &message, None, None)
                    .await
            }
            Ok(SwitchoverStatement::Check(target)) => {
                let rows = self.run_switchover_check(&target).await;
                let schema = Schema::new(vec![
                    crate::Column::new("check", crate::DataType::Text),
                    crate::Column::new("ok", crate::DataType::Boolean),
                    crate::Column::new("detail", crate::DataType::Text),
                ]);
                self.send_query_result(&schema, &rows).await?;
                self.send_ready_for_query().await
            }
            Ok(SwitchoverStatement::To(target)) => match self.run_switchover(&target).await {
                Ok(row) => {
                    let schema = Schema::new(vec![
                        crate::Column::new("new_primary", crate::DataType::Text),
                        crate::Column::new("epoch", crate::DataType::Int8),
                        crate::Column::new("final_sequence", crate::DataType::Int8),
                        crate::Column::new("this_node", crate::DataType::Text),
                        crate::Column::new("other_standbys", crate::DataType::Text),
                    ]);
                    self.send_query_result(&schema, &[row]).await?;
                    self.send_ready_for_query().await
                }
                Err((code, message, hint)) => self.send_error("ERROR", code, &message, None, hint).await,
            },
        }
    }

    /// Whether this session may run `SWITCHOVER` (either form) — it swaps
    /// this node's role with a standby's and ends every session: an admin
    /// session (`crate::admin`, the one rule). `Err`: the 42501 message.
    fn switchover_privilege(&self) -> std::result::Result<(), String> {
        self.admin_denial("SWITCHOVER").map_or(Ok(()), Err)
    }

    /// `SWITCHOVER CHECK`'s rows.
    #[cfg(feature = "ha-tier1")]
    async fn run_switchover_check(&mut self, target: &str) -> Vec<Tuple> {
        crate::replication::promote::switchover::check(target)
            .await
            .into_iter()
            .map(|row| {
                Tuple::new(vec![
                    Value::String(row.check.to_string()),
                    Value::Boolean(row.ok),
                    Value::String(row.detail),
                ])
            })
            .collect()
    }

    #[cfg(not(feature = "ha-tier1"))]
    async fn run_switchover_check(&mut self, _target: &str) -> Vec<Tuple> {
        vec![Tuple::new(vec![
            Value::String("primary".to_string()),
            Value::Boolean(false),
            Value::String("this build has no physical replication (the ha-tier1 feature)".to_string()),
        ])]
    }

    /// The switchover itself, from this session's side: exempt from the
    /// termination of its own primary's fence, its hold on the store
    /// released once the target accepted, then the answer.
    #[cfg(feature = "ha-tier1")]
    async fn run_switchover(
        &mut self,
        target: &str,
    ) -> std::result::Result<Tuple, (&'static str, String, Option<String>)> {
        use crate::network::protocol::sqlstate;
        use crate::replication::promote::switchover;
        if self.transaction_status != TransactionStatus::Idle || self.implicit_transaction {
            return Err((
                sqlstate::ACTIVE_SQL_TRANSACTION,
                "SWITCHOVER cannot run inside a transaction block".to_string(),
                None,
            ));
        }
        // Answered first, then closed: its own primary's fence does not end it.
        if let Some(ticket) = &self.session_ticket {
            ticket.set_exempt(true);
        }
        let caller = format!(
            "backend {} ({})",
            self.database.session_backend_pid(self.session_id).unwrap_or(0),
            self.session_ticket
                .as_ref()
                .and_then(|ticket| ticket.peer().map(str::to_string))
                .unwrap_or_else(|| "local client".to_string())
        );
        let running = match switchover::begin(target, caller).await {
            Ok(running) => running,
            Err(refusal) => {
                if let Some(ticket) = &self.session_ticket {
                    ticket.set_exempt(false);
                }
                return Err((
                    sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE,
                    refusal.message,
                    refusal.hint,
                ));
            }
        };
        // The demotion releases the store: this session lets go of it now.
        self.release_database_for_promotion(running.placeholder());
        let done = running.termination_message();
        let answer = running.answer().await;
        self.owe_termination(match &answer {
            Ok(_) => done,
            Err(_) => "terminating connection: the switchover did not complete (its error says what to run); \
                       reconnect"
                .to_string(),
        });
        match answer {
            Ok(switched) => Ok(Tuple::new(vec![
                Value::String(switched.new_primary),
                Value::Int8(i64::try_from(switched.epoch).unwrap_or(i64::MAX)),
                Value::Int8(i64::try_from(switched.final_sequence).unwrap_or(i64::MAX)),
                Value::String(format!("standby ({})", switched.demotion)),
                Value::String(if switched.other_standbys.is_empty() {
                    "none".to_string()
                } else {
                    switched.other_standbys.join("; ")
                }),
            ])),
            Err(reason) => Err((sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE, reason, None)),
        }
    }

    #[cfg(not(feature = "ha-tier1"))]
    async fn run_switchover(
        &mut self,
        _target: &str,
    ) -> std::result::Result<Tuple, (&'static str, String, Option<String>)> {
        Err((
            crate::network::protocol::sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE,
            "SWITCHOVER needs physical replication, and this build has none (the ha-tier1 feature)".to_string(),
            None,
        ))
    }

    /// The promotion itself (`crate::replication::promote::online`), from
    /// this session's side: exempt from the termination of its own
    /// promotion, its hold on the standby's store released, then the answer.
    #[cfg(feature = "ha-tier1")]
    async fn run_pg_promote(&mut self, call: &PgPromoteCall) -> std::result::Result<bool, PgPromoteRefusal> {
        use crate::replication::promote::online;
        let state = crate::network::protocol::sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE;
        let wait_seconds = u64::try_from(call.wait_seconds)
            .ok()
            .filter(|seconds| (1..=online::MAX_WAIT_SECONDS).contains(seconds))
            .ok_or_else(|| PgPromoteRefusal {
                code: crate::network::protocol::sqlstate::INVALID_PARAMETER_VALUE,
                message: format!(
                    "\"wait_seconds\" must be between 1 and {} (it was {})",
                    online::MAX_WAIT_SECONDS,
                    call.wait_seconds
                ),
                hint: Some(PG_PROMOTE_USAGE.to_string()),
            })?;
        // Answered first, then closed: its own promotion does not end it.
        if let Some(ticket) = &self.session_ticket {
            ticket.set_exempt(true);
        }
        let request = online::PromoteCall {
            wait: call.wait,
            wait_seconds,
            backend_pid: self.database.session_backend_pid(self.session_id).unwrap_or(0),
            client: self
                .session_ticket
                .as_ref()
                .and_then(|ticket| ticket.peer().map(str::to_string)),
            switchover: None,
        };
        let started = match online::request(request).await {
            Ok(started) => started,
            Err(refusal) => {
                if let Some(ticket) = &self.session_ticket {
                    ticket.set_exempt(false);
                }
                return Err(PgPromoteRefusal {
                    code: state,
                    message: refusal.message,
                    hint: refusal.hint,
                });
            }
        };
        self.release_database_for_promotion(started.placeholder());
        let promoted = started.termination_message();
        let answer = started.answer().await;
        // Its startup said `in_hot_standby = on`: it redials, like every
        // other session (spec P5.2 §2). An aborted promotion closes it too:
        // it let go of the store and is served by the empty placeholder.
        let message = match &answer {
            Ok(_) => promoted,
            Err(_) => online::ABORTED_CALLER_TERMINATION.to_string(),
        };
        self.owe_termination(message);
        answer.map_err(|reason| PgPromoteRefusal {
            code: state,
            message: reason,
            hint: None,
        })
    }

    #[cfg(not(feature = "ha-tier1"))]
    async fn run_pg_promote(&mut self, _call: &PgPromoteCall) -> std::result::Result<bool, PgPromoteRefusal> {
        Err(PgPromoteRefusal {
            code: crate::network::protocol::sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE,
            message: "pg_promote promotes a physical standby, and this build has no physical replication (the \
                      ha-tier1 feature)"
                .to_string(),
            hint: None,
        })
    }

    /// Spec P5.2 §2: let go of the standby's store before its promotion
    /// reopens it — the session (and any transaction of it, read-only on a
    /// standby) is ended on it, and this session is served by `placeholder`,
    /// the empty database the listeners serve while there is no store, until
    /// it closes.
    #[cfg(feature = "ha-tier1")]
    fn release_database_for_promotion(&mut self, placeholder: Arc<EmbeddedDatabase>) {
        let _ = self.database.destroy_session(self.session_id);
        if let Ok(session_id) = placeholder.create_network_session("pg_wire") {
            self.session_id = session_id;
        }
        self.catalog = PgCatalog::with_database(Arc::clone(&placeholder));
        self.local_wire_cache.clear();
        let engine = placeholder.storage.instance_id();
        self.session_handles = placeholder.session_handles(self.session_id);
        self.database = placeholder;
        self.transaction_status = TransactionStatus::Idle;
        self.implicit_transaction = false;
        self.notify_mailbox = None;
        self.publish_origin();
        // Spec P5.2 §8.A: the store is let go of (both handles above were
        // replaced): the promotion stops counting this session as a holder.
        if let Some(ticket) = &self.session_ticket {
            ticket.serve(engine);
        }
    }

    /// Handle exactly one statement, with its audit record when the audit
    /// log is installed (`crate::audit::sink`). The statement itself is run
    /// by [`Self::handle_single_query_unaudited`].
    pub(super) async fn handle_single_query(&mut self, query: &str) -> Result<()> {
        // No log, or one that does not record this statement's class: one
        // atomic load, then the statement.
        let statement = pg_skip_leading_comments(query);
        let class = crate::audit::sink::recorded_class(statement);
        // A synchronous class (ddl, role) does not run when its record could
        // not be written (`[audit] on_error = "refuse"`).
        if let Err(e) = crate::audit::sink::preflight(class) {
            return Err(Error::query_execution(e.to_string()));
        }
        let reported_before = class.map(|_| self.begin_audited_statement());
        // ONE await of the statement for both cases: a second call site would
        // put a second copy of its (large) future into this one.
        let result = Box::pin(self.handle_single_query_unaudited(query)).await;
        if let Some(reported_before) = reported_before {
            self.finish_audited_statement(statement, &result, reported_before);
        }
        result
    }

    /// Extended-protocol `Execute` with its audit record. The statement text
    /// is the prepared one (parameters as `$n`, values not recorded).
    /// `SET ROLE` and the other statements `Execute` hands to the
    /// simple-query path are recorded there, once.
    async fn handle_execute_audited(&mut self, portal_name: String, max_rows: i32) -> Result<()> {
        // The statement text is fetched only while a log is installed, and
        // kept only when the log records its class.
        let audited = crate::audit::sink::active()
            .and_then(|_| self.prepared_statements.portal_query(&portal_name))
            .and_then(|query| {
                let statement = pg_skip_leading_comments(&query);
                crate::audit::sink::recorded_class(statement)
                    .filter(|class| *class != crate::audit::chain::EventClass::Connection)
                    .map(|class| (statement.to_string(), class))
            });
        if let Err(e) = crate::audit::sink::preflight(audited.as_ref().map(|(_, class)| *class)) {
            return Err(Error::query_execution(e.to_string()));
        }
        let reported_before = audited.as_ref().map(|_| self.begin_audited_statement());
        // ONE await for both cases (see `handle_single_query`).
        let result = self.handle_execute_extended(portal_name, max_rows).await;
        if let (Some((statement, _)), Some(reported_before)) = (audited, reported_before) {
            self.finish_audited_statement(&statement, &result, reported_before);
        }
        result
    }

    /// Reset the error tracking an audited statement reads; returns what
    /// [`Self::finish_audited_statement`] restores.
    fn begin_audited_statement(&mut self) -> bool {
        let reported_before = self.statement_error_reported;
        self.statement_error_reported = false;
        self.last_error_code.clear();
        reported_before
    }

    /// Append the record of a statement that ran. Its answer is on the wire
    /// already: a record that cannot be written now is logged and counted
    /// (`/metrics`), not turned into a second answer; `preflight` is what
    /// refuses beforehand.
    fn finish_audited_statement(&mut self, statement: &str, result: &Result<()>, reported_before: bool) {
        let outcome = match result {
            Err(e) => sqlstate_for_error(e).to_string(),
            Ok(()) if self.statement_error_reported && !self.last_error_code.is_empty() => self.last_error_code.clone(),
            Ok(()) if self.statement_error_reported => "error".to_string(),
            Ok(()) => "ok".to_string(),
        };
        self.statement_error_reported |= reported_before;
        if let Err(e) = crate::audit::sink::record_statement(&self.audit_context(), statement, &outcome, 0) {
            tracing::error!("audit log: statement not recorded: {e}");
        }
    }

    /// Handle exactly one statement. All pre-existing `handle_query`
    /// logic lives here so the per-statement response sequence stays
    /// unchanged from v3.12's behaviour.
    // SAFETY: results[0] is guarded by !results.is_empty() check.
    #[allow(clippy::indexing_slicing)]
    async fn handle_single_query_unaudited(&mut self, query: &str) -> Result<()> {
        tracing::debug!("Simple query: {}", query);
        // v01.1: every classification below reads the first word, so a leading
        // `/* … */` or `-- …` comment (Hibernate use_sql_comments, EF Core
        // TagWith, proxy route hints) must not hide it. The comment is dropped
        // here, once, for classification and execution alike; a statement that
        // is only comments becomes empty and is answered EmptyQueryResponse.
        let query = pg_skip_leading_comments(query);
        self.maybe_attach_notify_mailbox_for_sql(query);
        if self.reject_guarded_standby_statement(query, false).await? {
            return Ok(());
        }
        if self.transaction_status != TransactionStatus::Failed {
            let trimmed_semi = query.trim().trim_end_matches(';').trim_end();
            if !self.implicit_transaction
                && self.transaction_status == TransactionStatus::Idle
                && trimmed_semi.eq_ignore_ascii_case("BEGIN")
            {
                self.rollback_failed_transaction_for_recovery()?;
                if let Err(e) = self.begin_fast_session_txn() {
                    return self.send_error_for_query(&e, false).await;
                }
                self.emit_pending_session_notices().await?;
                self.transaction_status = TransactionStatus::InTransaction;
                return self.send_command_complete_and_ready("BEGIN").await;
            }
            if self.transaction_status == TransactionStatus::InTransaction
                && (trimmed_semi.eq_ignore_ascii_case("COMMIT") || trimmed_semi.eq_ignore_ascii_case("END"))
            {
                if let Err(e) = self.commit_fast_session_txn().await {
                    if !self.database.session_in_transaction(self.session_id) {
                        self.transaction_status = TransactionStatus::Idle;
                    }
                    return Err(e);
                }
                self.transaction_status = TransactionStatus::Idle;
                return self.send_command_complete_and_ready("COMMIT").await;
            }
        }
        if self.transaction_status != TransactionStatus::Failed
            && matches!(query.as_bytes().first().copied(), Some(b'S' | b's' | b'R' | b'r'))
        {
            let scoped = self.session_handles.as_ref().map(|h| h.1.as_ref());
            if let Some(res) = self
                .database
                .try_fast_plain_session_guc_scoped(self.session_id, scoped, query)
            {
                match res {
                    Ok(tag) => return self.send_command_complete_and_ready(tag).await,
                    Err(e) => {
                        self.send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                            .await?;
                        return Ok(());
                    }
                }
            }
        }
        if let Some(fast_res) = self.try_handle_simple_fast_query(query).await {
            return fast_res;
        }
        // Spec P5.2 §2: answered by this session, never the evaluator.
        if let Some(call) = parse_pg_promote(query) {
            return self.answer_pg_promote(call, None).await;
        }
        // Spec R3b: so is a switchover (on the primary).
        if let Some(statement) = parse_switchover_statement(query) {
            return self.answer_switchover(statement).await;
        }
        #[cfg(feature = "ha-tier1")]
        if let Some(statement) = crate::replication::online_ops::statement::parse(query) {
            return self.answer_online_ha(statement, None).await;
        }
        tracing::debug!("Executing query: {}", query);

        // `DO $$ … $$` / `DO LANGUAGE … $$ … $$` blocks: see
        // `handle_do_block` (plain SQL here, control flow in the engine).
        if pg_looks_like_do_block(query.trim()) {
            return Box::pin(self.handle_do_block(query)).await;
        }

        // KanttBan #23 (v3.31.1 phase 2.2): rewrite PG's
        // `SELECT FROM …` shorthand (empty projection, valid in
        // PG inside EXISTS subqueries) to `SELECT 1 FROM …`.
        // sqlparser-rs doesn't accept the empty-projection form,
        // and drizzle-kit's getColumnsInfoQuery uses it heavily in
        // an EXISTS subquery for SERIAL detection. Hoisting the
        // rewrite into a single helper so every wire-protocol path
        // (simple-query here, extended-query in handler_extended.rs)
        // benefits.
        let rewritten = pg_rewrite_table_shorthand(&pg_rewrite_empty_projection(query));
        let query = rewritten.as_str();

        // Check for empty query
        if query.trim().is_empty() {
            self.send_message(BackendMessage::EmptyQueryResponse).await?;
            self.send_ready_for_query().await?;
            return Ok(());
        }

        // COPY ... FROM STDIN / TO STDOUT is a wire sub-protocol — handle it
        // here, before the normal parse/plan path (item 2c). parse_copy returns
        // None for any non-STDIN/STDOUT SQL, so everything else falls through.
        if let Some(copy_stmt) = super::copy::parse_copy(query) {
            // HDB-004: this dispatch runs BEFORE the generic aborted-block
            // guard further down, so COPY used to be the one statement a
            // failed transaction block still accepted — the server answered
            // CopyInResponse and the client happily streamed a whole file at a
            // block that had already given up. Apply the same 25P02 here, and
            // never send CopyInResponse.
            if self.transaction_status == TransactionStatus::Failed {
                return self.send_failed_transaction_error().await;
            }
            return self.handle_copy(copy_stmt).await;
        }

        // Handle transaction commands. ONE classifier ([`classify_transaction_control`])
        // is shared with the extended-Execute guard and with the engine's two
        // session entry points, so `END` / `ABORT` / `COMMIT WORK` /
        // `ROLLBACK TRANSACTION` cannot be understood here and missed there.
        let trimmed = query.trim();
        let txn_control = classify_transaction_control(trimmed);
        if txn_control == Some(TxnControl::Begin) {
            let modes = match Self::extract_begin_modes(trimmed) {
                Ok(m) => m,
                Err(msg) => {
                    return self.send_error("ERROR", "42601", &msg, None, None).await;
                }
            };

            if self.implicit_transaction {
                if !modes.is_empty() {
                    return self
                        .send_error(
                            "ERROR",
                            "25001",
                            "SET TRANSACTION ISOLATION LEVEL must be called before any query",
                            None,
                            None,
                        )
                        .await;
                }
                self.implicit_transaction = false;
                self.transaction_status = TransactionStatus::InTransaction;
            } else if self.transaction_status == TransactionStatus::InTransaction {
                self.send_message(BackendMessage::NoticeResponse {
                    severity: "WARNING".to_string(),
                    code: "25001".to_string(),
                    message: "there is already a transaction in progress".to_string(),
                })
                .await?;
            } else {
                self.rollback_failed_transaction_for_recovery()?;
                if let Err(e) = self
                    .database
                    .begin_transaction_for_session_with_modes(self.session_id, modes)
                {
                    return self.send_error_for_query(&e, false).await;
                }
                self.emit_pending_session_notices().await?;
                self.transaction_status = TransactionStatus::InTransaction;
            }
            self.send_command_complete_and_ready("BEGIN").await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "MERGE ") && EmbeddedDatabase::is_branch_binding_statement(trimmed) {
            let session_id = self.session_id;
            let database = std::sync::Arc::clone(&self.database);
            let answered = crate::runtime_offload::offload_statement(|| {
                database.try_handle_session_branch_statement(session_id, trimmed)
            });
            match answered {
                Ok(Some((rows, schema))) => {
                    self.send_query_result(&schema, &rows).await?;
                }
                Ok(None) => self.send_command_complete("MERGE BRANCH").await?,
                Err(e) => {
                    self.send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                        .await?;
                    return Ok(());
                }
            }
            self.send_ready_for_query().await?;
            return Ok(());
        } else if self.answer_set_node_alias(trimmed).await? {
            return Ok(());
        } else if starts_with_icase(trimmed, "SET SESSION CHARACTERISTICS") {
            let tail = Self::strip_prefix_icase(trimmed, "SET SESSION CHARACTERISTICS")
                .map(str::trim)
                .and_then(|s| Self::strip_prefix_icase(s, "AS"))
                .map(str::trim)
                .and_then(|s| Self::strip_prefix_icase(s, "TRANSACTION"))
                .map(str::trim);
            let Some(tail) = tail else {
                return self
                    .send_error(
                        "ERROR",
                        "42601",
                        "syntax error in SET SESSION CHARACTERISTICS",
                        None,
                        None,
                    )
                    .await;
            };
            match crate::session::isolation::parse_transaction_modes_strict(tail) {
                Ok(modes) if !modes.is_empty() => {
                    if let Err(e) = self.database.set_session_characteristics(self.session_id, modes) {
                        return self.send_error_for_query(&e, false).await;
                    }
                    self.send_command_complete("SET").await?;
                    self.send_ready_for_query().await?;
                    return Ok(());
                }
                _ => {
                    return self
                        .send_error("ERROR", "22023", "Invalid transaction mode", None, None)
                        .await;
                }
            }
        } else if starts_with_icase(trimmed, "SET TRANSACTION")
            && !starts_with_icase(trimmed, "SET TRANSACTION SNAPSHOT")
        {
            let tail = Self::strip_prefix_icase(trimmed, "SET TRANSACTION")
                .map(str::trim)
                .unwrap_or("");
            match crate::session::isolation::parse_transaction_modes_strict(tail) {
                Ok(modes) if !modes.is_empty() => {
                    if self.transaction_status == TransactionStatus::Idle && !self.implicit_transaction {
                        self.send_message(BackendMessage::NoticeResponse {
                            severity: "WARNING".to_string(),
                            code: "25P01".to_string(),
                            message: "SET TRANSACTION can only be used in transaction blocks".to_string(),
                        })
                        .await?;
                        self.send_command_complete("SET").await?;
                        self.send_ready_for_query().await?;
                        return Ok(());
                    }
                    if let Err(e) = self.database.set_session_transaction_modes(self.session_id, modes) {
                        return self.send_error_for_query(&e, false).await;
                    }
                    self.emit_pending_session_notices().await?;
                    self.send_command_complete("SET").await?;
                    self.send_ready_for_query().await?;
                    return Ok(());
                }
                _ => {
                    return self
                        .send_error("ERROR", "22023", "Invalid transaction mode", None, None)
                        .await;
                }
            }
        } else if starts_with_icase(trimmed, "SET ")
            && !starts_with_icase(trimmed, "SET TRANSACTION")
            && !starts_with_icase(trimmed, "SET SESSION CHARACTERISTICS")
        {
            // sprinter 6bc4a4040eb7 (B1): `SET heliosdb.branch = 'x'` binds THIS
            // connection to branch `x` — the same binding `USE BRANCH x` makes.
            // The generic ack at the bottom of this chain would otherwise
            // swallow it (acked, applied nowhere).
            if EmbeddedDatabase::is_branch_binding_statement(trimmed) {
                if let Err(e) = self
                    .database
                    .try_handle_session_branch_statement(self.session_id, trimmed)
                {
                    self.send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                        .await?;
                    return Ok(());
                }
                self.send_command_complete("SET").await?;
                self.send_ready_for_query().await?;
                return Ok(());
            }
            if let Some(msg) = EmbeddedDatabase::readonly_durable_commit_error(trimmed) {
                self.send_error("ERROR", "55P02", msg, None, None).await?;
                return Ok(());
            }
            // R1.3-p2: session-scoped synchronous_commit (PG-compatible).
            match EmbeddedDatabase::parse_synchronous_commit_statement(trimmed) {
                Ok(Some(value)) => {
                    if let Err(e) = self.database.set_session_synchronous_commit(self.session_id, value) {
                        self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                        return Ok(());
                    }
                    self.send_command_complete("SET").await?;
                    self.send_ready_for_query().await?;
                    return Ok(());
                }
                Err(e) => {
                    self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                    return Ok(());
                }
                Ok(None) => {}
            }
            match EmbeddedDatabase::parse_result_cache_statement(trimmed) {
                Ok(Some(value)) => {
                    if let Err(e) = self.database.set_session_result_cache(self.session_id, value) {
                        self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                        return Ok(());
                    }
                    self.send_command_complete("SET").await?;
                    self.send_ready_for_query().await?;
                    return Ok(());
                }
                Err(e) => {
                    self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                    return Ok(());
                }
                Ok(None) => {}
            }
            // Item 9: SET helios.fast_autocommit = on|off — intercept before the
            // generic ack below (which would silently drop an unknown SET).
            match EmbeddedDatabase::parse_helios_fast_autocommit_statement(trimmed) {
                Ok(Some(value)) => {
                    if let Err(e) = self.database.set_session_fast_autocommit(self.session_id, value) {
                        self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                        return Ok(());
                    }
                    // Item 10: GUC_REPORT — echo the new value so a capability-
                    // probing pool observes the change.
                    self.send_parameter_status("helios.fast_autocommit", if value { "on" } else { "off" })
                        .await?;
                    self.send_command_complete("SET").await?;
                    self.send_ready_for_query().await?;
                    return Ok(());
                }
                Err(e) => {
                    self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                    return Ok(());
                }
                Ok(None) => {}
            }
            // `SET ROLE <x>` / `SET SESSION AUTHORIZATION <x>`: run on THIS
            // session, which decides whether its role may switch. Never the
            // generic ack below: a client that believes it dropped to a
            // restricted role must have done so, or be told it did not.
            if Self::parse_set_role_target(trimmed).is_some() {
                if let Err(e) = self.database.execute_for_session(self.session_id, trimmed) {
                    self.send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                        .await?;
                    return Ok(());
                }
                self.send_command_complete("SET").await?;
                self.send_ready_for_query().await?;
                return Ok(());
            }
            if EmbeddedDatabase::is_search_path_statement(trimmed) {
                // `SET search_path` is a per-session schema selector: store it on
                // THIS connection's session, never the shared embedded field, so
                // a concurrent connection's search_path can't steer this one's
                // bare names.
                if let Err(e) = self.database.try_handle_session_search_path(self.session_id, trimmed) {
                    self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                    return Ok(());
                }
            } else if EmbeddedDatabase::is_set_constraints_statement(trimmed) {
                // Keep timing and deferred validation on this session's
                // transaction, as the extended protocol does.
                if let Err(e) = self.database.execute_for_session(self.session_id, trimmed) {
                    self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                    return Ok(());
                }
            } else if EmbeddedDatabase::is_session_isolation_guc_statement(trimmed) {
                if let Err(e) = self.database.try_handle_session_isolation_guc(self.session_id, trimmed) {
                    return self.send_error_for_query(&e, false).await;
                }
                self.emit_pending_session_notices().await?;
                self.send_command_complete("SET").await?;
                self.send_ready_for_query().await?;
                return Ok(());
            } else if EmbeddedDatabase::is_session_guc_statement(trimmed) {
                // sprinter a3077a3f68d8: a USER-SETTABLE GUC — `statement_timeout`,
                // `work_mem`, `bulk_load_mode`, the planner switches. It lands on
                // THIS session, resolved from the session id.
                //
                // Two defects close here at once. The generic `CommandComplete("SET")`
                // at the bottom of this chain used to SWALLOW `SET statement_timeout`
                // whole — the same "silently acked a SET that did nothing" class as
                // HC4's `SET ROLE` — while `SET bulk_load_mode` was routed through
                // `database.execute()` on the arm below and flipped a PROCESS-WIDE
                // storage flag for every other connection.
                //
                // It must NOT go through `database.execute()`: that is the
                // session-less funnel, whose per-statement backend is the HANDLE's,
                // so the write would land on a slot shared by every embedded and
                // REST caller instead of on this connection.
                match self.database.try_handle_session_guc(self.session_id, trimmed) {
                    Ok(Some(_))
                        if !super::wire_format::is_wire_format_guc_statement(trimmed)
                            && !EmbeddedDatabase::is_application_name_statement(trimmed)
                            && !EmbeddedDatabase::is_timeout_guc_statement(trimmed)
                            && Self::readonly_shard_param_set_error(trimmed).is_none() =>
                    {
                        self.send_command_complete_and_ready("SET").await?;
                        return Ok(());
                    }
                    Ok(_) => {}
                    Err(e) => {
                        self.send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                            .await?;
                        return Ok(());
                    }
                }
            } else if EmbeddedDatabase::is_fk_setting_statement(trimmed) {
                // The remaining FK knobs (`fk_validation`, `foreign_key_checks`)
                // stay on the process-wide storage engine; the generic ack below
                // would drop them. `bulk_load_mode` no longer reaches here — the
                // session-scoped arm above claims both of its spellings.
                // Privileges: they reach every connection, so this session's
                // role is asked first.
                let outcome = self
                    .database
                    .privilege_precheck_for_session(self.session_id, trimmed)
                    .and_then(|()| self.database.execute(trimmed));
                if let Err(e) = outcome {
                    let state = if crate::privileges::gate::is_permission_error(&e) {
                        "42501"
                    } else {
                        "22023"
                    };
                    self.send_error("ERROR", state, &e.to_string(), None, None).await?;
                    return Ok(());
                }
            }
            // GH#28: the connection-lifetime GUCs. The two idle names are
            // stored on THIS session and take effect on the next wait;
            // `authentication_timeout` is postmaster-scoped and is REFUSED
            // (55P02) — never the generic ack below, which would be the same
            // "silently acked a security-relevant SET" defect as HC4 SET ROLE.
            if let Some(msg) = Self::readonly_shard_param_set_error(trimmed) {
                self.send_error("ERROR", "55P02", &msg, None, None).await?;
                return Ok(());
            }
            if let Some(handled) = self.handle_timeout_guc_statement(trimmed, "SET").await? {
                return Ok(handled);
            }
            // sprinter f4f5d450e816: `SET` / `SET LOCAL application_name`. The
            // generic ack below would drop it — the same "silently acked a SET
            // that did nothing" defect as HC4's `SET ROLE` — and this is the one
            // GUC every driver sets, so the drop was universal.
            if EmbeddedDatabase::is_application_name_statement(trimmed) {
                if let Err(e) = self
                    .database
                    .try_handle_session_application_name(self.session_id, trimmed)
                {
                    self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                    return Ok(());
                }
                // PostgreSQL marks `application_name` GUC_REPORT: the server
                // echoes every change as a ParameterStatus so a pool/driver can
                // track it without a round trip. psycopg and JDBC both read it.
                let value = self
                    .database
                    .session_application_name(self.session_id)
                    .unwrap_or_default();
                self.send_parameter_status("application_name", &value).await?;
                self.send_command_complete("SET").await?;
                self.send_ready_for_query().await?;
                return Ok(());
            }
            {
                let mut wf = self.session_wire_format();
                if let Some(outcome) = super::wire_format::try_apply_set_wire_guc(trimmed, &mut wf) {
                    match outcome {
                        Ok(update) => {
                            self.set_session_wire_format(wf);
                            if let Some((name, val)) = update.parameter_status {
                                self.send_parameter_status(name, &val).await?;
                            }
                            self.send_command_complete("SET").await?;
                            self.send_ready_for_query().await?;
                            return Ok(());
                        }
                        Err(err) => {
                            self.send_error("ERROR", err.code, &err.message, err.detail, None)
                                .await?;
                            return Ok(());
                        }
                    }
                }
            }
            // Handle generic SET commands for client compatibility.
            self.send_command_complete("SET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if trimmed.trim_end_matches(';').trim().eq_ignore_ascii_case("RESET ALL") {
            // PostgreSQL `RESET ALL` resets all runtime parameters except role/session_authorization.
            self.database.reset_all_session_settings(self.session_id, false);
            self.send_reset_parameter_statuses_and_complete("RESET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ") && {
            let mut words = trimmed
                .get(6..)
                .unwrap_or("")
                .trim()
                .trim_end_matches(';')
                .split_whitespace();
            match (words.next(), words.next(), words.next()) {
                (Some(w1), None, None) => {
                    w1.eq_ignore_ascii_case("role") || w1.eq_ignore_ascii_case("session_authorization")
                }
                (Some(w1), Some(w2), None) => {
                    w1.eq_ignore_ascii_case("session") && w2.eq_ignore_ascii_case("authorization")
                }
                _ => false,
            }
        } {
            // `RESET ROLE` / `RESET SESSION AUTHORIZATION`: back to the role
            // this session authenticated as.
            if let Err(e) = self.database.execute_for_session(self.session_id, trimmed) {
                self.send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                    .await?;
                return Ok(());
            }
            self.send_command_complete("RESET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if let Some(msg) = starts_with_icase(trimmed, "RESET ")
            .then(|| EmbeddedDatabase::readonly_durable_commit_error(trimmed))
            .flatten()
        {
            self.send_error("ERROR", "55P02", msg, None, None).await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ")
            && trimmed[6..]
                .trim()
                .trim_end_matches(';')
                .trim()
                .eq_ignore_ascii_case("result_cache")
        {
            if let Err(e) = self.database.set_session_result_cache(self.session_id, None) {
                self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                return Ok(());
            }
            self.send_command_complete("RESET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ")
            && trimmed[6..]
                .trim()
                .trim_end_matches(';')
                .trim()
                .eq_ignore_ascii_case("synchronous_commit")
        {
            // R1.3-p2: back to the storage.durable_commit default.
            if let Err(e) = self.database.set_session_synchronous_commit(self.session_id, None) {
                self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                return Ok(());
            }
            self.send_command_complete("RESET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ")
            && trimmed[6..]
                .trim()
                .trim_end_matches(';')
                .trim()
                .eq_ignore_ascii_case("helios.fast_autocommit")
        {
            // Item 9: RESET helios.fast_autocommit -> default (off).
            let _ = self.database.set_session_fast_autocommit(self.session_id, false);
            self.send_parameter_status("helios.fast_autocommit", "off").await?; // item 10 GUC_REPORT
            self.send_command_complete("RESET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ") && crate::sql::Parser::is_reset_branch(trimmed) {
            let session_id = self.session_id;
            let database = std::sync::Arc::clone(&self.database);
            let res = crate::runtime_offload::offload_statement(|| database.execute_for_session(session_id, trimmed));
            match res {
                Ok(_) => self.send_command_complete_and_ready("RESET BRANCH").await?,
                Err(e) => {
                    self.send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                        .await?;
                }
            }
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ") && EmbeddedDatabase::is_branch_binding_statement(trimmed) {
            // sprinter 6bc4a4040eb7 (B1): `RESET heliosdb.branch` returns THIS
            // connection to main — never another connection.
            if let Err(e) = self
                .database
                .try_handle_session_branch_statement(self.session_id, trimmed)
            {
                self.send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                    .await?;
                return Ok(());
            }
            self.send_command_complete("RESET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ") && EmbeddedDatabase::is_search_path_statement(trimmed) {
            // RESET search_path -> back to `public` for THIS session only.
            if let Err(e) = self.database.set_session_current_schema(self.session_id, None) {
                self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                return Ok(());
            }
            self.send_command_complete("RESET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ") && EmbeddedDatabase::is_session_isolation_guc_statement(trimmed)
        {
            if let Err(e) = self.database.try_handle_session_isolation_guc(self.session_id, trimmed) {
                return self.send_error_for_query(&e, false).await;
            }
            self.send_command_complete("RESET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ") && EmbeddedDatabase::is_application_name_statement(trimmed) {
            // sprinter f4f5d450e816: `RESET application_name` -> the empty
            // string (PostgreSQL's default VALUE), on THIS session only.
            if let Err(e) = self
                .database
                .try_handle_session_application_name(self.session_id, trimmed)
            {
                self.send_error("ERROR", "22023", &e.to_string(), None, None).await?;
                return Ok(());
            }
            self.send_parameter_status("application_name", "").await?; // GUC_REPORT
            self.send_command_complete("RESET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ") && super::wire_format::is_wire_format_guc_statement(trimmed) {
            let _ = self.database.try_handle_session_guc(self.session_id, trimmed);
            let mut wf = self.session_wire_format();
            if let Some(update) = super::wire_format::try_apply_reset_wire_guc(trimmed, &mut wf) {
                self.set_session_wire_format(wf);
                if let Some((name, val)) = update.parameter_status {
                    self.send_parameter_status(name, &val).await?;
                }
            }
            self.send_command_complete("RESET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ") && EmbeddedDatabase::is_session_guc_statement(trimmed) {
            // sprinter a3077a3f68d8: `RESET statement_timeout` (and every other
            // user-settable GUC) drops THIS session's override. Without this arm
            // it fell through to the generic execution path and reached
            // `execute_for_session` -> the process-global registry, so one
            // connection's RESET rewrote a value every other connection read.
            if let Err(e) = self.database.try_handle_session_guc(self.session_id, trimmed) {
                self.send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                    .await?;
                return Ok(());
            }
            self.send_command_complete_and_ready("RESET").await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "RESET ") && EmbeddedDatabase::is_timeout_guc_statement(trimmed) {
            // GH#28: RESET idle_session_timeout / idle_in_transaction_session_timeout
            // -> back to the listener policy for THIS session; RESET
            // authentication_timeout is refused like SET.
            if let Some(handled) = self.handle_timeout_guc_statement(trimmed, "RESET").await? {
                return Ok(handled);
            }
            self.send_command_complete("RESET").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "SHOW ") && !crate::sql::Parser::is_show_branches(trimmed) && {
            #[cfg(feature = "ha-tier1")]
            {
                !crate::sql::Parser::is_cluster_status(trimmed) && !crate::sql::Parser::is_show_topology(trimmed)
            }
            #[cfg(not(feature = "ha-tier1"))]
            {
                true
            }
        } {
            // Handle SHOW commands for client compatibility
            let param = trimmed[5..].trim().trim_end_matches(';').trim();
            if param.eq_ignore_ascii_case("all") {
                let (schema, rows) = self.show_all_result();
                // PostgreSQL's tag for SHOW is `SHOW`, not `SELECT n`; a proxy
                // that reads session state from SHOW ALL checks it.
                self.send_query_result_tagged(&schema, &rows, "SHOW").await?;
                self.send_ready_for_query().await?;
                return Ok(());
            }
            let (col_name, value) = self.resolve_any_show_parameter(param)?;
            let schema = Schema::new(vec![crate::Column::new(&col_name, crate::DataType::Text)]);
            let row = Tuple::new(vec![Value::String(value)]);
            let rows = vec![row];
            self.send_query_result_tagged(&schema, &rows, "SHOW").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        } else if starts_with_icase(trimmed, "PRAGMA ") || trimmed.eq_ignore_ascii_case("PRAGMA") {
            // SQLite drop-in: accept and stub PRAGMA. `table_info(t)` returns
            // SQLite-shaped column rows; everything else returns an empty
            // ack so sqlite3-driven apps don't blow up on schema-introspection
            // / connection-tuning calls that have no PG analogue.
            if let Some((name, arg)) = crate::sql::sqlite_compat::parse_pragma(trimmed) {
                match name.to_lowercase().as_str() {
                    "table_info" => {
                        let table = arg.unwrap_or_default();
                        // strip surrounding quotes / brackets
                        let table = table
                            .trim()
                            .trim_matches(|c| c == '\'' || c == '"' || c == '`')
                            .to_string();
                        // sprinter ccebc95977f1: a catalog read, off the async worker.
                        let rows = crate::runtime_offload::offload_statement(|| self.pragma_table_info(&table))?;
                        let schema = Schema::new(vec![
                            crate::Column::new("cid", crate::DataType::Int4),
                            crate::Column::new("name", crate::DataType::Text),
                            crate::Column::new("type", crate::DataType::Text),
                            crate::Column::new("notnull", crate::DataType::Int4),
                            crate::Column::new("dflt_value", crate::DataType::Text),
                            crate::Column::new("pk", crate::DataType::Int4),
                        ]);
                        self.send_query_result(&schema, &rows).await?;
                        self.send_ready_for_query().await?;
                        return Ok(());
                    }
                    _ => {
                        // Acknowledge unknown / connection-tuning PRAGMAs as no-ops.
                        // Includes: foreign_keys, journal_mode, synchronous, busy_timeout,
                        // cache_size, temp_store, locking_mode, etc.
                        tracing::debug!("PRAGMA stubbed (no-op): {} = {:?}", name, arg);
                        self.send_command_complete("PRAGMA").await?;
                        self.send_ready_for_query().await?;
                        return Ok(());
                    }
                }
            } else {
                self.send_command_complete("PRAGMA").await?;
                self.send_ready_for_query().await?;
                return Ok(());
            }
        } else if let Some(TxnControl::Commit { chain }) = txn_control {
            // `COMMIT`, and its synonym `END`, in every spelling the shared
            // classifier accepts. Handle commit even if no transaction is
            // active (PostgreSQL warns but succeeds).
            let mut closed_a_transaction = false;
            if self.transaction_status == TransactionStatus::InTransaction {
                // HDB-008: the ENGINE can now refuse this COMMIT — either the
                // deferred-FK check fails, or the engine marked the transaction
                // aborted on an error path that never reached
                // `mark_transaction_failed_after_error` (so this handler still
                // believes it is `InTransaction`). Both have already ENDED the
                // transaction in the engine, so the connection must not be left
                // reporting `InTransaction` on the next ReadyForQuery — the
                // client would think it still had a block open.
                if let Err(e) = self.database.commit_transaction_for_session(self.session_id) {
                    if !self.database.session_in_transaction(self.session_id) {
                        self.transaction_status = TransactionStatus::Idle;
                    }
                    return Err(e);
                }
                closed_a_transaction = true;
            } else if self.transaction_status == TransactionStatus::Failed {
                self.rollback_failed_transaction_for_recovery()?;
                self.transaction_status = TransactionStatus::Idle;
                self.send_command_complete_and_ready("ROLLBACK").await?;
                return Ok(());
            } else {
                self.send_message(BackendMessage::NoticeResponse {
                    severity: "WARNING".to_string(),
                    code: "25P01".to_string(),
                    message: "there is no transaction in progress".to_string(),
                })
                .await?;
                // HDB-004: PostgreSQL emits that warning for a COMMIT inside an
                // implicit block AND commits the block — the statements before
                // it stay committed no matter what the rest of the message
                // does. `closed_a_transaction` stays false on purpose: no
                // EXPLICIT block was closed, so `AND CHAIN` does not apply, and
                // the next statement of the batch opens a fresh implicit block.
                self.close_implicit_block()?;
            }
            // `AND CHAIN` must open the next transaction immediately, or the
            // statements that follow would silently autocommit — the exact
            // atomicity hole this item exists to close. Like PostgreSQL, chain
            // only when a live transaction was actually closed.
            self.transaction_status = if chain && closed_a_transaction {
                self.database.begin_transaction_for_session(self.session_id)?;
                self.emit_pending_session_notices().await?;
                TransactionStatus::InTransaction
            } else {
                TransactionStatus::Idle
            };
            // PostgreSQL reports `END` with the COMMIT tag.
            self.send_command_complete_and_ready("COMMIT").await?;
            return Ok(());
        } else if let Some(TxnControl::Rollback { chain }) = txn_control {
            // `ROLLBACK`, and its synonym `ABORT`. Handle rollback even if no
            // transaction is active (PostgreSQL warns but succeeds).
            let mut closed_a_transaction = false;
            if matches!(
                self.transaction_status,
                TransactionStatus::InTransaction | TransactionStatus::Failed
            ) {
                if self.database.session_in_transaction(self.session_id) {
                    self.database.rollback_transaction_for_session(self.session_id)?;
                }
                closed_a_transaction = true;
            } else {
                self.send_message(BackendMessage::NoticeResponse {
                    severity: "WARNING".to_string(),
                    code: "25P01".to_string(),
                    message: "there is no transaction in progress".to_string(),
                })
                .await?;
                // HDB-004: the COMMIT arm's mirror image — warn, and discard
                // the implicit block a multi-statement simple query opened.
                self.abort_implicit_block();
            }
            self.transaction_status = if chain && closed_a_transaction {
                self.database.begin_transaction_for_session(self.session_id)?;
                self.emit_pending_session_notices().await?;
                TransactionStatus::InTransaction
            } else {
                TransactionStatus::Idle
            };
            // PostgreSQL reports `ABORT` with the ROLLBACK tag.
            self.send_command_complete_and_ready("ROLLBACK").await?;
            return Ok(());
        } else if let Some(target) = Self::parse_discard_target(trimmed) {
            // Item 5: DISCARD resets session state without a reconnect, so a
            // connection pool can hand this physical connection to a different
            // client. DISCARD ALL is the pool's reset; the narrower forms are
            // accepted for compatibility.
            match target {
                "ALL" => {
                    if matches!(
                        self.transaction_status,
                        TransactionStatus::InTransaction | TransactionStatus::Failed
                    ) && self.database.session_in_transaction(self.session_id)
                    {
                        self.database.rollback_transaction_for_session(self.session_id)?;
                    }
                    // HDB-004: a pool's reset must also discard the implicit
                    // block of the batch it is part of, or the next client to
                    // get this connection inherits an open transaction.
                    self.abort_implicit_block();
                    self.transaction_status = TransactionStatus::Idle;
                    self.prepared_statements.clear_all()?;
                    self.database.discard_sql_prepared_for_session(self.session_id);
                    // Spec 03: PostgreSQL documents `DISCARD ALL` as equivalent
                    // to a sequence that includes `SELECT pg_advisory_unlock_all()`.
                    // Without this a pooled connection recycled after a failed
                    // migration keeps holding key 72707369: the client believes
                    // the lock is gone, every other connection blocks forever,
                    // and the recycled session itself re-enters the lock (same
                    // owner) and appears to succeed. Session scope only — the
                    // transaction-scope holds died with the rollback above.
                    // One atomic load on the common path where nothing is held.
                    if crate::advisory_lock::manager().has_locks() {
                        crate::advisory_lock::manager().unlock_all(self.session_id);
                    }
                    // Reset session branch, GUCs, cursors, roles, and transaction defaults in one lock pass.
                    self.database.close_session_cursors(self.session_id);
                    self.database.reset_all_session_settings(self.session_id, true);
                    self.send_reset_parameter_statuses().await?;
                }
                "PLANS" => {
                    self.prepared_statements.clear_all()?;
                    self.database.discard_sql_prepared_for_session(self.session_id);
                }
                // Nano has no session-scoped temp tables or sequence caches to
                // drop; accept and ack for client compatibility.
                _ => {}
            }
            self.send_command_complete(&format!("DISCARD {target}")).await?;
            self.send_ready_for_query().await?;
            return Ok(());
        }

        // HDB-008: `ROLLBACK TO SAVEPOINT` is the ONE statement PostgreSQL lets
        // a client run inside an aborted transaction block — it is how a client
        // recovers a failed block WITHOUT discarding the work that preceded the
        // savepoint. The blanket 25P02 guard below refused it too, so a wire
        // client had no way back and the savepoint was useless exactly when it
        // mattered. On success the block is usable again (`InTransaction`); on
        // failure (an unknown savepoint name) it stays `Failed` and the error
        // propagates to the dispatcher, which renders ErrorResponse +
        // ReadyForQuery. The command tag is whatever the ordinary
        // `InTransaction` path produces for this statement, so the two routes
        // cannot drift.
        if self.transaction_status == TransactionStatus::Failed && txn_control == Some(TxnControl::RollbackToSavepoint)
        {
            let affected = self.database.execute_for_session(self.session_id, trimmed)?;
            // Ask the ENGINE whether a transaction survived, never assume it.
            // `execute_for_session` falls through to the session-less
            // `execute()` when this session has no transaction, so an `Ok` here
            // is not by itself proof that this connection is back inside a
            // block. Believing it marked the connection `InTransaction` with no
            // engine transaction behind it, and every later write silently
            // autocommitted while the client was told it was in a transaction.
            //
            // sprinter 37a5968e7698: that fall-through used to resolve the
            // PROCESS-WIDE savepoint stack and could therefore succeed against a
            // savepoint belonging to some other connection (or to a transaction
            // that had already ended). Savepoints are now per-transaction, so
            // the session-less leg resolves an implicit statement transaction's
            // empty stack and reports 3B001 instead. The check below stays
            // regardless: it asks the engine rather than trusting the result.
            self.transaction_status = if self.database.session_in_transaction(self.session_id) {
                TransactionStatus::InTransaction
            } else {
                TransactionStatus::Idle
            };
            let tag = self.get_command_tag(trimmed, affected);
            self.send_command_complete(&tag).await?;
            self.send_ready_for_query().await?;
            return Ok(());
        }

        if self.transaction_status == TransactionStatus::Failed {
            return self.send_failed_transaction_error().await;
        }

        // v01.4 (GitHub #54): `DEALLOCATE [PREPARE] name | ALL` reaches the
        // statements a client prepared with the protocol's Parse message, not
        // only those of SQL `PREPARE`. psycopg 3 (libpq before 17) and pgjdbc
        // drop their server-side statements this way.
        if let Some(target) = Self::parse_deallocate_target(trimmed) {
            let tag = self.deallocate(target)?;
            self.send_command_complete(tag).await?;
            self.send_ready_for_query().await?;
            return Ok(());
        }

        // A standby never runs a write. On a physical standby the guard above
        // (`reject_guarded_standby_statement`) already refused it; this covers a
        // process whose HA role says standby without that guard. Spec P2.1: the
        // transparent forwarding of writes to the primary is gone with the
        // native replication channel — a client writes to the primary itself.
        #[cfg(feature = "ha-tier1")]
        {
            use crate::replication::ha_state::ha_state;

            if ha_state().is_read_only() {
                let is_write = starts_with_icase(trimmed, "INSERT")
                    || starts_with_icase(trimmed, "REPLACE")
                    || starts_with_icase(trimmed, "UPDATE")
                    || starts_with_icase(trimmed, "DELETE")
                    || starts_with_icase(trimmed, "CREATE")
                    || starts_with_icase(trimmed, "DROP")
                    || starts_with_icase(trimmed, "ALTER")
                    || starts_with_icase(trimmed, "TRUNCATE");

                if is_write {
                    self.send_error(
                        "ERROR",
                        "25006",
                        "cannot execute write operations on a standby",
                        None,
                        Some("Connect directly to the primary for write operations.".to_string()),
                    )
                    .await?;
                    self.send_ready_for_query().await?;
                    return Ok(());
                }
            }
        }

        // Check for pg_catalog queries
        //
        // sprinter 1703dba8e82d: this interceptor answers `pg_class` /
        // `pg_tables` / `\dt` from `Catalog::list_tables()` WITHOUT entering
        // any `_for_session` engine funnel, so the per-statement scoped-state
        // thread-local those funnels install is not there. Publish the
        // namespace from the `SessionId` first, or this connection's `\dt`
        // would be filtered as if it had no session — hiding its OWN temp
        // tables. Costs nothing until some connection creates one.
        //
        // Scoped to the SYNCHRONOUS interception alone, never across the
        // `.await`s below: the guard is deliberately `!Send` so it cannot be
        // carried over a yield point onto a worker thread this connection has
        // since migrated away from.
        //
        // sprinter ccebc95977f1: the interceptor's text check runs here, on
        // the worker; only a statement it may answer reads the catalog, off
        // the async worker (`runtime_offload`) — every other one goes on to
        // its single execution handoff below.
        let intercepted = if PgCatalog::may_intercept(query) {
            crate::runtime_offload::offload_statement(|| {
                let _temp_ns = self.temp_namespace_guard();
                self.catalog.handle_query(query)
            })?
        } else {
            None
        };
        if let Some(result) = intercepted {
            let (schema, rows) = result;
            self.send_query_result(&schema, &rows).await?;
            self.send_ready_for_query().await?;
            return Ok(());
        }

        // Out of line: this function's own frame is already large in a debug build.
        if let Some(answer) = self.sql_std_simple_boxed(trimmed, query) {
            return answer.await;
        }

        // Execute query through database — unified row-returning classifier shared
        // with Extended Describe and Execute (`is_row_returning_sql`).
        let comment_stripped = pg_skip_leading_comments(trimmed).trim();
        let is_show_branches = crate::sql::Parser::is_show_branches(comment_stripped);
        let is_explain = is_explain_statement(trimmed);
        let cte = starts_with_cte(comment_stripped);
        let row_returning = is_row_returning_sql(trimmed);
        let is_shard_row_returning = !row_returning && crate::shard::statements::is_row_returning_shard_sql(trimmed);
        let is_dml_returning = !row_returning
            && (starts_with_icase(comment_stripped, "INSERT")
                || starts_with_icase(comment_stripped, "REPLACE")
                || starts_with_icase(comment_stripped, "UPDATE")
                || starts_with_icase(comment_stripped, "DELETE"))
            && has_top_level_returning_clause(trimmed);

        if row_returning && !cte && !is_explain {
            if !is_show_branches {
                if let Some((cached_rows, cached_schema)) = super::result_cache::probe_with_local(
                    &mut self.local_wire_cache,
                    &self.database,
                    self.session_id,
                    self.transaction_status,
                    self.implicit_transaction,
                    query,
                ) {
                    self.send_query_result(&cached_schema, cached_rows.as_slice()).await?;
                    self.send_ready_for_query().await?;
                    return Ok(());
                }
            }
            let cached_query = if is_show_branches
                || self.database.session_in_transaction(self.session_id)
                || self.database.session_schema_active(self.session_id)
                || self.database.session_holds_temp_tables(self.session_id)
            {
                None
            } else {
                self.database
                    .try_cached_query_with_schema_for_session(self.session_id, query)
            };
            if let Some((cached_results, plan_schema)) = cached_query {
                let schema = Self::result_schema_for_rows(&plan_schema, cached_results.as_slice());
                self.send_query_result(&schema, cached_results.as_slice()).await?;
            } else {
                let cache_epoch = self.database.result_cache_epoch();
                match run_guarded(|| self.database.query_with_schema_for_session(self.session_id, query)) {
                    Ok((results, plan_schema)) => {
                        let schema = Self::result_schema_for_rows(&plan_schema, &results).into_owned();
                        if !is_show_branches {
                            let results_arc = std::sync::Arc::new(results);
                            let schema_arc = std::sync::Arc::new(schema.clone());
                            super::result_cache::store_with_local(
                                &mut self.local_wire_cache,
                                &self.database,
                                self.session_id,
                                self.transaction_status,
                                self.implicit_transaction,
                                query,
                                std::sync::Arc::clone(&results_arc),
                                &schema_arc,
                                cache_epoch,
                            );
                            self.send_query_result(&schema, results_arc.as_slice()).await?;
                        } else {
                            self.send_query_result(&schema, &results).await?;
                        }
                    }
                    Err(e) => {
                        if self.suppress_ready_for_query {
                            return Err(e);
                        }
                        self.send_error_for_query_with_sql(&e, false, Some(query)).await?;
                        return Ok(());
                    }
                }
            }
        } else if row_returning || is_shard_row_returning {
            let (results, plan_schema) =
                run_guarded(|| self.database.query_with_schema_for_session(self.session_id, query))?;
            let schema = Self::result_schema_for_rows(&plan_schema, &results);
            if is_explain {
                self.send_query_result_tagged(&schema, &results, "EXPLAIN").await?;
            } else {
                self.send_query_result(&schema, &results).await?;
            }
        } else if is_dml_returning {
            // DML with RETURNING clause: PostgreSQL ALWAYS emits RowDescription
            // (even when 0 rows match) followed by DataRows and the DML command tag
            // (`INSERT 0 n`, `UPDATE n`, `DELETE n`).
            // It is run again after a write conflict in there.
            let (affected, tuples) =
                run_guarded(|| self.database.execute_returning_for_session(self.session_id, query))?;
            let schema = self.derive_returning_schema(query).unwrap_or_else(|_| {
                if let Some(first) = tuples.first() {
                    first.schema()
                } else {
                    Schema::new(vec![])
                }
            });
            let tag = self.get_command_tag(query, affected);
            self.send_query_result_tagged(&schema, &tuples, &tag).await?;
        } else {
            // W3.3: autocommit same-row write-conflict retry (default OFF). The
            // gate is autocommit-only — an open explicit txn surfaces 40001
            // untouched. `op` captures `&self.database` (not `&self`), so the
            // future stays Send for the spawned connection task.
            let policy = self.database.statement_retry_policy();
            let retriable = policy.is_enabled() && !self.database.session_in_transaction(self.session_id);
            let db = &self.database;
            let sid = self.session_id;
            let affected = run_with_retry(policy, retriable, || db.execute_for_session(sid, query)).await?;
            let tag = self.get_command_tag(query, affected);
            self.send_command_complete(&tag).await?;
        }

        self.send_ready_for_query().await?;
        Ok(())
    }

    /// The schema a simple-query `RowDescription` is typed from (GH#23) — a
    /// HYBRID, decided per column:
    ///
    /// * a column the plan carries with its catalog identity
    ///   (`source_table` / `source_table_name` stamped), or any column whose
    ///   plan type is NOT `Text` → the PLAN's type: declared column types,
    ///   the same source the extended protocol's Describe reads. VARCHAR is
    ///   1043, a NULL first row keeps its declared type, TIMESTAMPTZ is 1184.
    /// * a column whose plan type IS `Text` and that carries no catalog
    ///   identity → the first non-NULL value in that position across the rows
    ///   (`text` where every row is NULL). `TypeInference` falls back to
    ///   `Text` for every scalar function it does not know (`coalesce`,
    ///   `nullif`, `nextval`, `pg_try_advisory_lock`, `date_trunc`, …), and
    ///   Text-by-fallback is indistinguishable from a genuine text expression
    ///   — so for that class the row's value is the better witness, exactly
    ///   as the pre-GH#23 sniff typed it. A simple-protocol client (psycopg2)
    ///   therefore never sees a type get WORSE than it was: `SELECT nextval(…)`
    ///   stays int8, `SELECT coalesce(n, 0)` stays int4.
    ///
    /// A plan-less result (a utility that hands back bare rows under an empty
    /// schema) is typed from the rows alone, `column_<i>` names.
    fn result_schema_for_rows<'a>(plan_schema: &'a Schema, rows: &[Tuple]) -> std::borrow::Cow<'a, Schema> {
        if plan_schema.columns.is_empty() {
            return if rows.is_empty() {
                std::borrow::Cow::Borrowed(plan_schema)
            } else {
                std::borrow::Cow::Owned(Self::schema_from_rows(rows))
            };
        }
        let needs_sniff = |col: &crate::Column| {
            matches!(col.data_type, crate::DataType::Text)
                && col.source_table.is_none()
                && col.source_table_name.is_none()
        };
        if rows.is_empty() || !plan_schema.columns.iter().any(|col| needs_sniff(col)) {
            return std::borrow::Cow::Borrowed(plan_schema);
        }
        let columns = plan_schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                if !needs_sniff(col) {
                    return col.clone();
                }
                let mut sniffed = col.clone();
                sniffed.data_type = Self::sniff_column_type(rows, i);
                sniffed
            })
            .collect();
        std::borrow::Cow::Owned(Schema::new(columns))
    }

    /// The type of the first non-NULL value in position `i` across `rows`;
    /// `text` where every row is NULL (a NULL is never typed as anything).
    fn sniff_column_type(rows: &[Tuple], i: usize) -> crate::DataType {
        rows.iter()
            .filter_map(|r| r.values.get(i))
            .find(|v| !matches!(v, Value::Null))
            .map(Value::data_type)
            .unwrap_or(crate::DataType::Text)
    }

    /// No-plan fallback for [`Self::result_schema_for_rows`]: `column_<i>`
    /// names, each typed from the first non-NULL value in that position.
    fn schema_from_rows(rows: &[Tuple]) -> Schema {
        let width = rows.iter().map(|r| r.values.len()).max().unwrap_or(0);
        Schema::new(
            (0..width)
                .map(|i| crate::Column::new(format!("column_{i}"), Self::sniff_column_type(rows, i)))
                .collect(),
        )
    }

    // Extended protocol methods are in handler_extended.rs module

    /// Handle SCRAM-SHA-256 authentication flow
    // SAFETY: parts[1] and parts[2] are guarded by parts.len() >= 3 check.
    #[allow(clippy::indexing_slicing)]
    async fn handle_scram_authentication(&mut self) -> StartupResult<()> {
        // Send AuthenticationSASL with SCRAM-SHA-256 mechanism
        self.send_message(BackendMessage::Authentication(AuthenticationMessage::ScramSha256))
            .await?;
        self.flush().await?; // Client must read challenge before responding

        // Wait for client-first-message (SASL initial response)
        // BUG-003 (restored iter-72): accept the parser's SaslInitialResponse
        // variant. Older handler only matched PasswordMessage, which read the
        // SCRAM body as if it were null-terminated and lost everything after
        // "SCRAM-SHA-256" — every libpq client then failed
        // `parse_scram_client_first` with "missing GS2 authzid slot".
        let client_first = match self.read_message().await? {
            Some(FrontendMessage::SaslInitialResponse { mechanism: _, data }) => String::from_utf8(data)
                .map_err(|e| Error::protocol(format!("SCRAM client-first-message not UTF-8: {}", e)))?,
            Some(FrontendMessage::PasswordMessage { password }) => password,
            _ => return Err(Error::protocol("Expected SASL initial response").into()),
        };

        tracing::debug!("Received client-first-message: {}", client_first);

        // Parse client-first-message per RFC 5802. Bug 2: the previous
        // parser ignored the GS2 header and misaligned every offset for
        // real clients (libpq, asyncpg, node-postgres, JDBC). Now
        // delegated to `auth::parse_scram_client_first`.
        // BUG-003 (Perf-73): per RFC 5802 + the Postgres SCRAM profile, the
        // SCRAM `n=` field is empty. Source the real username from the
        // StartupMessage that was stored on `self.username` during the
        // startup phase.
        let (_scram_user_unused, client_nonce_owned) = super::auth::parse_scram_client_first(&client_first)?;
        let username_owned = self
            .username
            .clone()
            .ok_or_else(|| Error::authentication("SCRAM authentication started without a startup-time user name"))?;
        let username: &str = &username_owned;
        let client_nonce: &str = &client_nonce_owned;

        tracing::info!("SCRAM authentication for user: {}", username);

        // GH#49: the name may be a SQL role's (read for every name).
        let role = self.role_login_credentials(username);

        // Get user credentials from password store
        let password_store = self
            .auth_manager
            .password_store()
            .ok_or_else(|| Error::authentication("SCRAM password store not configured"))?;

        // HDB-001: NEVER fail early for an unknown name. PostgreSQL's mock
        // authentication — an absent account is challenged with a deterministic
        // synthetic credential derived from the store's mock-authentication
        // secret, so `AuthenticationSASL` -> `AuthenticationSASLContinue` ->
        // uniform 28P01 is the exchange for every failure. `must_fail` is a
        // mandatory-rejection flag, NOT proof validity: it is honoured after
        // verification runs, so even a proof forged against the synthetic
        // credential cannot authenticate a name that does not exist.
        let (credentials, must_fail) = password_store.credentials_for_scram_with(username, role);

        // Create SCRAM state FROM THE STORED CREDENTIAL's salt and iteration
        // count (GH#20). `ScramAuthState::new` generates a fresh random salt per
        // connection; the server then advertised that random salt in `s=`, the
        // client derived its proof from it, and the server checked the result
        // against a `stored_key` derived from a COMPLETELY DIFFERENT salt chosen
        // at `add_user` time. The HMAC/XOR recovery therefore produced garbage
        // and the comparison failed for every password including the correct
        // one — `--auth scram-sha-256` could not authenticate anybody.
        let mut scram_state =
            ScramAuthState::with_credentials(username.to_string(), credentials.salt.clone(), credentials.iterations);
        scram_state.set_client_nonce(client_nonce.to_string());

        // Client-first-message-bare: take the bytes the client ACTUALLY sent
        // rather than reconstructing them.
        //
        // The SCRAM proof hashes this string, so it must be byte-identical to
        // the client's own copy. Reconstructing as `n=,r={nonce}` happens to be
        // right for libpq (the Postgres SCRAM profile leaves `n=` empty), but it
        // silently corrupts the AuthMessage for any client that sends a non-empty
        // `n=` or a mandatory-extension field, which RFC 5802 permits. The bare
        // portion is simply everything after the GS2 header, i.e. after the
        // second comma — so slice it out instead of guessing.
        let client_first_bare = match super::auth::scram_client_first_bare(&client_first) {
            Some(bare) => bare.to_string(),
            None => format!("n=,r={}", client_nonce),
        };
        scram_state.set_client_first_message_bare(client_first_bare);

        // Generate server-first-message
        let server_first = scram_state.build_server_first_message()?;

        tracing::debug!("Sending server-first-message: {}", server_first);

        // Send AuthenticationSASLContinue with server-first-message
        self.send_message(BackendMessage::Authentication(
            AuthenticationMessage::ScramSha256Continue {
                data: server_first.as_bytes().to_vec(),
            },
        ))
        .await?;
        self.flush().await?; // Client must read continue before responding

        // Wait for client-final-message. BUG-003 (Perf-73): SCRAM client-final
        // arrives as a SASLResponse (no mechanism prefix), not a PasswordMessage.
        let client_final = match self.read_message().await? {
            Some(FrontendMessage::SaslResponse { data }) => String::from_utf8(data)
                .map_err(|e| Error::protocol(format!("SCRAM client-final-message not UTF-8: {}", e)))?,
            Some(FrontendMessage::PasswordMessage { password }) => password,
            _ => return Err(Error::protocol("Expected SASL response").into()),
        };

        tracing::debug!("Received client-final-message: {}", client_final);

        // Parse client-final-message
        // Format: c=channel-binding,r=nonce,p=proof
        let final_parts: Vec<&str> = client_final.split(',').collect();
        if final_parts.len() < 3 {
            return Err(Error::protocol("Invalid SCRAM client-final-message").into());
        }

        // Extract proof
        let proof_part = final_parts
            .iter()
            .find(|p| p.starts_with("p="))
            .ok_or_else(|| Error::protocol("Missing proof in client-final-message"))?;
        let client_proof_b64 = proof_part
            .strip_prefix("p=")
            .ok_or_else(|| Error::protocol("Invalid proof format"))?;

        // Build client-final-message-without-proof
        let client_final_without_proof: Vec<&str> =
            final_parts.iter().filter(|p| !p.starts_with("p=")).copied().collect();
        let client_final_without_proof = client_final_without_proof.join(",");

        // Verify the proof BEFORE consulting `must_fail`, so an absent account
        // does the same cryptographic work as a present one. (Source ordering
        // is not claimed as a constant-time guarantee.)
        let proof_result = scram_state.verify_client_proof_classified(
            client_proof_b64,
            &client_final_without_proof,
            &credentials.stored_key,
            &credentials.server_key,
        );
        let server_signature = match proof_result {
            Ok(signature) if !must_fail => signature,
            // A genuinely malformed client-final-message stays a protocol
            // violation; it is decided before any credential is consulted, so
            // it is identical for known and unknown names.
            Err(ScramProofError::Malformed(message)) => return Err(Error::protocol(message).into()),
            // Everything else — a bad proof, or a good proof against a
            // synthetic credential — is the ONE uniform credential rejection.
            // The real reason is debug-logged only; it never reaches the wire.
            other => {
                tracing::debug!(
                    user = %username,
                    unknown_user = must_fail,
                    proof_verified = other.is_ok(),
                    "SCRAM authentication rejected"
                );
                return Err(Self::password_rejection(username));
            }
        };

        tracing::info!("SCRAM authentication successful for user: {}", username);

        // Build server-final-message
        let server_final = scram_state.build_server_final_message(&server_signature)?;

        tracing::debug!("Sending server-final-message: {}", server_final);

        // Send AuthenticationSASLFinal with server-final-message
        self.send_message(BackendMessage::Authentication(
            AuthenticationMessage::ScramSha256Final {
                data: server_final.as_bytes().to_vec(),
            },
        ))
        .await?;

        // AuthenticationOk — REQUIRED, and it was missing (GH#20, second half).
        // Per the PostgreSQL protocol, AuthenticationSASLFinal is followed by
        // AuthenticationOk; libpq stays in CONNECTION_AWAITING_RESPONSE until it
        // arrives and rejects any non-'R' message. Without this the next byte
        // this handler sends is ParameterStatus ('S'), so even a perfectly
        // verified proof ended in
        // "expected authentication request from server, but received S".
        // The three other authenticating arms all send it; SCRAM did not.
        self.send_auth_ok().await?;

        // Authentication successful
        self.authenticated = true;
        self.username = Some(username.to_string());

        Ok(())
    }

    /// Send query results: ONE wire plan (`codec::wire_plan`) feeds both the
    /// RowDescription and every DataRow, so the advertised type and the
    /// encoded text form of each column come from the same premise (GH#23).
    pub(super) async fn send_query_result(&mut self, schema: &Schema, rows: &[Tuple]) -> Result<()> {
        let tag = format!("SELECT {}", rows.len());
        self.send_query_result_tagged(schema, rows, &tag).await
    }

    /// [`send_query_result`](Self::send_query_result) with the CommandComplete
    /// tag given (`SHOW` for SHOW and SHOW ALL, as PostgreSQL sends).
    async fn send_query_result_tagged(&mut self, schema: &Schema, rows: &[Tuple], tag: &str) -> Result<()> {
        let plan = super::codec::wire_plan(schema, &[]);
        let fields = super::codec::field_descriptions(schema, &plan);
        self.send_message(BackendMessage::RowDescription { fields }).await?;
        self.send_data_rows_direct(rows, &plan).await?;
        self.send_command_complete(tag).await?;
        Ok(())
    }

    /// Extended-protocol DataRow emission under the portal's wire plan
    /// (R5.W1 + GH#23): an all-text plan streams through the direct encoder;
    /// any binary column goes through the per-row conversion path, where the
    /// declared-type binary encoder (`codec::encode_binary`) lives. The plan
    /// — not the raw Bind request — decides each column's format, so the
    /// DataRow agrees with the RowDescription Describe built from the same
    /// plan. Wire output is identical either way for text columns: both
    /// encoders share the same per-type text forms.
    pub(super) async fn send_data_rows_with_formats(
        &mut self,
        rows: &[Tuple],
        plan: &[super::codec::ColumnCodec],
    ) -> Result<()> {
        if super::codec::all_text(plan) {
            return self.send_data_rows_direct(rows, plan).await;
        }
        const DATA_ROW_FLUSH_AT: usize = 64 * 1024;
        const MAX_WIRE_ROW_BYTES: usize = (1usize << 30) - 1;
        let nondefault_wf = self.session_wire_format_if_nondefault();
        let mut itoa_buf = itoa::Buffer::new();
        let mut ryu_buf = ryu::Buffer::new();
        self.write_buf.clear();
        for row in rows {
            if estimate_raw_tuple_bytes(row) > MAX_WIRE_ROW_BYTES {
                if !self.write_buf.is_empty() {
                    let _ = self.stream.write_all(&self.write_buf).await;
                    self.write_buf.clear();
                }
                return Err(Error::sql_state(
                    "54000",
                    "row is too big: exceeds PostgreSQL wire row size limit (1 GiB)",
                ));
            }
            // A cell the declared type cannot represent in binary refuses the
            // whole row (22P03) — rows already sent stand, exactly as a
            // runtime error mid-query does in PostgreSQL.
            if let Err(err) = super::direct_row_encode::encode_data_row_with_formats_direct(
                &mut self.write_buf,
                row,
                plan,
                nondefault_wf.as_ref(),
                &mut itoa_buf,
                &mut ryu_buf,
            ) {
                if !self.write_buf.is_empty() {
                    let _ = self.stream.write_all(&self.write_buf).await;
                    self.write_buf.clear();
                }
                return Err(err);
            }
            if self.write_buf.len() >= DATA_ROW_FLUSH_AT {
                self.stream
                    .write_all(&self.write_buf)
                    .await
                    .map_err(|e| Error::network(format!("Failed to write DataRow batch: {e}")))?;
                self.write_buf.clear();
            }
        }
        if !self.write_buf.is_empty() {
            self.stream
                .write_all(&self.write_buf)
                .await
                .map_err(|e| Error::network(format!("Failed to write DataRow batch: {e}")))?;
            self.write_buf.clear();
        }
        Ok(())
    }

    /// Stream DataRows through the direct Tuple encoder (text format).
    ///
    /// Encodes rows into chunks before writing — keeps the zero-clone
    /// per-value encoding of [`Self::encode_data_row_direct`] while avoiding
    /// one async write per result row. Used by the simple-query path and,
    /// since R5.W1, by extended-protocol Execute whenever every requested
    /// result format is text (format code 0) — which is what mainstream
    /// drivers request.
    pub(super) async fn send_data_rows_direct(
        &mut self,
        rows: &[Tuple],
        plan: &[super::codec::ColumnCodec],
    ) -> Result<()> {
        const DATA_ROW_FLUSH_AT: usize = 64 * 1024;
        const MAX_WIRE_ROW_BYTES: usize = (1usize << 30) - 1;
        if let Some(wf) = self.session_wire_format_if_nondefault() {
            for row in rows {
                if row.values.len() != plan.len() {
                    return Err(crate::storage::row_shape::refuse_mismatched_row(
                        row.values.len(),
                        plan.len(),
                    ));
                }
                if estimate_raw_tuple_bytes(row) > MAX_WIRE_ROW_BYTES {
                    return Err(Error::sql_state(
                        "54000",
                        "row is too big: exceeds PostgreSQL wire row size limit (1 GiB)",
                    ));
                }
                let values: Vec<Option<Vec<u8>>> = row
                    .values
                    .iter()
                    .enumerate()
                    .map(|(idx, val)| super::wire_format::format_value_text_with_settings(val, plan.get(idx), &wf))
                    .collect();
                let encoded_bytes: usize = values
                    .iter()
                    .map(|v| 4usize.saturating_add(v.as_ref().map_or(0, Vec::len)))
                    .fold(6usize, usize::saturating_add);
                if encoded_bytes > MAX_WIRE_ROW_BYTES {
                    return Err(Error::sql_state(
                        "54000",
                        format!("row is too big ({encoded_bytes} bytes, maximum {MAX_WIRE_ROW_BYTES})"),
                    ));
                }
                self.send_message(BackendMessage::DataRow { values }).await?;
            }
            return Ok(());
        }
        self.write_buf.clear();
        for row in rows {
            // Spec R5.2: a row of another width than its RowDescription ends the
            // statement with an error, and the client can parse everything it was
            // sent. The rows before it stand, as with a runtime error mid-query.
            if row.values.len() != plan.len() {
                let refused = crate::storage::row_shape::refuse_mismatched_row(row.values.len(), plan.len());
                if !self.write_buf.is_empty() {
                    self.stream
                        .write_all(&self.write_buf)
                        .await
                        .map_err(|e| Error::network(format!("Failed to send query rows: {}", e)))?;
                    self.write_buf.clear();
                }
                return Err(refused);
            }
            if estimate_raw_tuple_bytes(row) > MAX_WIRE_ROW_BYTES {
                if !self.write_buf.is_empty() {
                    self.stream
                        .write_all(&self.write_buf)
                        .await
                        .map_err(|e| Error::network(format!("Failed to send query rows: {}", e)))?;
                    self.write_buf.clear();
                }
                return Err(Error::sql_state(
                    "54000",
                    "row is too big: exceeds PostgreSQL wire row size limit (1 GiB)",
                ));
            }
            let row_start = self.write_buf.len();
            self.encode_data_row_direct(row, plan);
            let row_bytes = self.write_buf.len().saturating_sub(row_start);
            if row_bytes > MAX_WIRE_ROW_BYTES {
                self.write_buf.truncate(row_start);
                if !self.write_buf.is_empty() {
                    self.stream
                        .write_all(&self.write_buf)
                        .await
                        .map_err(|e| Error::network(format!("Failed to send query rows: {}", e)))?;
                    self.write_buf.clear();
                }
                return Err(Error::sql_state(
                    "54000",
                    format!("row is too big ({row_bytes} bytes, maximum {MAX_WIRE_ROW_BYTES})"),
                ));
            }
            if self.write_buf.len() >= DATA_ROW_FLUSH_AT {
                self.stream
                    .write_all(&self.write_buf)
                    .await
                    .map_err(|e| Error::network(format!("Failed to send query rows: {}", e)))?;
                self.write_buf.clear();
            }
        }
        if !self.write_buf.is_empty() {
            self.stream
                .write_all(&self.write_buf)
                .await
                .map_err(|e| Error::network(format!("Failed to send query rows: {}", e)))?;
            self.write_buf.clear();
        }
        Ok(())
    }

    /// Send a backend message (write only, no flush).
    /// Caller is responsible for flushing at the end of a response cycle.
    /// COPY ... FROM STDIN wire sub-protocol (v3.58 item 2c). Sends
    /// CopyInResponse, drains CopyData frames until CopyDone/CopyFail, parses
    /// the text rows, and bulk-inserts them in batches. TO STDOUT and non-text
    /// formats return a clear error for now (added in a 2c follow-up). Row
    /// decoding + injection-safe INSERT construction live in the unit-tested
    /// `copy` module.
    async fn handle_copy(&mut self, copy: super::copy::CopyStatement) -> Result<()> {
        use super::copy::CopyFormat;
        // An option that is not implemented is refused, never ignored (copy_options).
        if let Some(e) = copy.option_error.clone() {
            return self.send_error("ERROR", e.code, &e.message, None, None).await;
        }
        if copy.freeze {
            self.send_message(BackendMessage::NoticeResponse {
                severity: "NOTICE".to_string(),
                code: "00000".to_string(),
                message: "COPY FREEZE has no effect: rows are visible as soon as the COPY commits".to_string(),
            })
            .await?;
        }
        if copy.to_stdout {
            return self.handle_copy_to_stdout(&copy).await;
        }
        if copy.format == CopyFormat::Binary {
            return self.handle_copy_binary_from_stdin(copy).await;
        }

        let (_, rel_name, _, _) = match self.resolve_copy_target_columns(&copy) {
            Ok(v) => v,
            Err((code, msg)) => return self.send_error("ERROR", code, &msg, None, None).await,
        };
        // Privileges: INSERT is asked before the client is told to send rows
        // (the same check the load makes; with no rows it changes nothing).
        if let Some(Err(e)) = self
            .database
            .copy_bulk_insert_for_session(self.session_id, &rel_name, &copy.columns, &[])
        {
            if crate::privileges::gate::is_permission_error(&e) {
                return self.send_error("ERROR", "42501", &e.to_string(), None, None).await;
            }
        }

        // Ready to receive: text/CSV format (overall_format = 0).
        let ncols = copy.columns.len();
        self.send_message(BackendMessage::CopyInResponse {
            overall_format: 0,
            column_formats: vec![0i16; ncols],
        })
        .await?;
        self.flush().await?;

        const STREAM_BATCH_ROWS: usize = 32_768;
        const STREAM_BATCH_BYTES: usize = 16 * 1024 * 1024;

        let max_buffered_rows = self.database.copy_max_buffered_rows();
        let max_record_bytes = self.database.copy_max_record_bytes();
        let batch_row_limit = if max_buffered_rows == 0 {
            STREAM_BATCH_ROWS
        } else {
            max_buffered_rows.min(STREAM_BATCH_ROWS)
        };
        let mut decoder = super::copy::CopyStreamDecoder::new(copy.format, max_buffered_rows, max_record_bytes);
        let fast_table = match copy.schema.as_deref() {
            Some(schema) if !schema.eq_ignore_ascii_case("public") => copy.relation_name(),
            _ => copy.table.clone(),
        };
        let copy_owns_txn = !self.database.session_in_transaction(self.session_id);
        let mut txn_started = false;
        let mut used_fast_stream = false;
        let mut header_stripped = false;
        let mut total_inserted: usize = 0;
        let mut stream_err: Option<Error> = None;
        let mut client_fail: Option<String> = None;
        let mut cancelled = false;

        loop {
            let next_msg = if self.buffer.is_empty() {
                match tokio::time::timeout(std::time::Duration::from_millis(25), self.read_message()).await {
                    Ok(res) => res?,
                    Err(_elapsed) => {
                        if cancelled || self.take_cancel_flag() {
                            self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
                            return self
                                .send_error("ERROR", "57014", "canceling statement due to user request", None, None)
                                .await;
                        }
                        continue;
                    }
                }
            } else {
                self.read_message().await?
            };
            match next_msg {
                Some(FrontendMessage::CopyData(chunk)) => {
                    if !cancelled && self.take_cancel_flag() {
                        cancelled = true;
                    }
                    if !cancelled && stream_err.is_none() && !decoder.overflowed() {
                        {
                            let _cps = crate::copy_phase_stats::time(crate::copy_phase_stats::Phase::Decode, 0);
                            decoder.push(&chunk);
                        }
                        if !decoder.overflowed()
                            && (decoder.buffered_rows() >= batch_row_limit
                                || decoder.buffered_bytes() >= STREAM_BATCH_BYTES)
                        {
                            let mut batch = decoder.take_buffered_rows();
                            if copy.header && !header_stripped && !batch.is_empty() {
                                batch.remove(0);
                                header_stripped = true;
                            }
                            if !batch.is_empty() {
                                if copy_owns_txn && !txn_started {
                                    if let Err(e) = self.database.begin_transaction_for_session(self.session_id) {
                                        stream_err = Some(e);
                                        continue;
                                    }
                                    txn_started = true;
                                }
                                match crate::runtime_offload::offload_statement(|| {
                                    self.apply_copy_batch_in_open_txn(
                                        &copy,
                                        &fast_table,
                                        batch,
                                        copy_owns_txn,
                                        used_fast_stream,
                                    )
                                })? {
                                    Ok((n, fast)) => {
                                        used_fast_stream = fast;
                                        total_inserted = total_inserted.saturating_add(n);
                                    }
                                    Err(e) => {
                                        self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
                                        txn_started = false;
                                        stream_err = Some(e);
                                    }
                                }
                            }
                        }
                    }
                }
                Some(FrontendMessage::CopyDone) => break,
                Some(FrontendMessage::CopyFail(msg)) => {
                    client_fail = Some(msg);
                    break;
                }
                // Connection ending mid-copy: abort without inserting.
                None | Some(FrontendMessage::Terminate) => {
                    self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
                    return Ok(());
                }
                Some(FrontendMessage::Flush | FrontendMessage::Sync) => continue,
                Some(_) => {
                    self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
                    return self
                        .send_error(
                            "ERROR",
                            "08P01",
                            "unexpected message during COPY FROM STDIN",
                            None,
                            None,
                        )
                        .await;
                }
            }
        }
        if let Some(msg) = client_fail {
            self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
            return self
                .send_error("ERROR", "57014", &format!("COPY from stdin failed: {msg}"), None, None)
                .await;
        }
        if cancelled || self.take_cancel_flag() {
            self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
            return self
                .send_error("ERROR", "57014", "canceling statement due to user request", None, None)
                .await;
        }

        if let Some(reason) = decoder.overflow_reason() {
            self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
            let detail = match reason {
                super::copy::CopyOverflow::Rows => {
                    format!("buffered row count exceeded copy_max_buffered_rows ({max_buffered_rows})")
                }
                super::copy::CopyOverflow::RecordBytes => {
                    format!("in-progress record size exceeded copy_max_record_bytes ({max_record_bytes})")
                }
            };
            return self
                .send_error(
                    "ERROR",
                    "54000",
                    &format!("COPY aborted: {detail}; no rows inserted"),
                    None,
                    None,
                )
                .await;
        }

        if let Some(e) = stream_err {
            self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
            let code = sqlstate_for_error(&e);
            return self
                .send_error("ERROR", code, &format!("COPY insert failed: {e}"), None, None)
                .await;
        }

        let mut remaining = {
            let _cps = crate::copy_phase_stats::time(crate::copy_phase_stats::Phase::Decode, 0);
            decoder.finish()
        };
        if copy.header && !header_stripped && !remaining.is_empty() {
            remaining.remove(0);
        }

        let finish_res = (|| -> Result<std::result::Result<usize, Error>> {
            if !remaining.is_empty() {
                if copy_owns_txn && !txn_started {
                    let (_, resolved_fast_table) = self.resolve_copy_target_relation(&copy);
                    let single_total = remaining.len();
                    remaining = match crate::runtime_offload::offload_statement(|| {
                        self.database.copy_bulk_insert_owned_for_session(
                            self.session_id,
                            &resolved_fast_table,
                            &copy.columns,
                            remaining,
                        )
                    }) {
                        Ok(Ok(_)) => return Ok(Ok(single_total)),
                        Ok(Err(e)) => return Ok(Err(e)),
                        Err(rows) => rows,
                    };
                    self.database.begin_transaction_for_session(self.session_id)?;
                    txn_started = true;
                }
                match crate::runtime_offload::offload_statement(|| {
                    self.apply_copy_batch_in_open_txn(
                        &copy,
                        &fast_table,
                        remaining,
                        copy_owns_txn,
                        used_fast_stream,
                    )
                })? {
                    Ok((n, _fast)) => total_inserted = total_inserted.saturating_add(n),
                    Err(e) => {
                        self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
                        return Ok(Err(e));
                    }
                }
            }
            if copy_owns_txn && txn_started {
                if let Err(e) = self.database.commit_transaction_for_session(self.session_id) {
                    self.cleanup_failed_copy_txn(copy_owns_txn, true);
                    return Ok(Err(e));
                }
            }
            Ok(Ok(total_inserted))
        })()?;

        match finish_res {
            Ok(total) => {
                self.send_command_complete(&format!("COPY {total}")).await?;
                self.send_ready_for_query().await
            }
            Err(e) => {
                let code = sqlstate_for_error(&e);
                self.send_error("ERROR", code, &format!("COPY insert failed: {e}"), None, None)
                    .await
            }
        }
    }

    /// Resolve `(effective_sql_schema, catalog_storage_key, Schema)` for
    /// `COPY <rel> ... FROM STDIN`, checking `pg_temp_<pid>` ahead of
    /// `session_search_path` when `copy.schema` is `None`.
    fn resolve_copy_target_inner(
        &self,
        copy: &super::copy::CopyStatement,
    ) -> Option<(Option<String>, String, crate::Schema)> {
        let _temp_ns = self.temp_namespace_guard();
        let _ddl_journal = self.database.session_ddl_journal_bind_guard(self.session_id);
        let catalog = self.database.storage.catalog();
        let mut candidates: Vec<(Option<String>, String)> = Vec::new();
        let session_temp_schema = if self.database.session_holds_temp_tables(self.session_id) {
            self.database
                .session_backend_pid(self.session_id)
                .ok()
                .map(crate::sql::temp_tables::temp_schema_for)
        } else {
            None
        };
        if let Some(explicit_schema) = &copy.schema {
            if explicit_schema == "pg_temp" {
                if let Some(ts) = session_temp_schema {
                    candidates.push((Some(ts.clone()), format!("{ts}.{}", copy.table)));
                }
            } else if explicit_schema == "public" {
                candidates.push((Some("public".to_string()), copy.table.clone()));
            } else {
                candidates.push((
                    Some(explicit_schema.clone()),
                    format!("{explicit_schema}.{}", copy.table),
                ));
            }
        } else {
            if let Some(ref ts) = session_temp_schema {
                candidates.push((Some(ts.clone()), format!("{ts}.{}", copy.table)));
            }
            for sp in self.database.session_search_path(self.session_id).unwrap_or_default() {
                if sp == "pg_temp" {
                    if let Some(ref ts) = session_temp_schema {
                        candidates.push((Some(ts.clone()), format!("{ts}.{}", copy.table)));
                    }
                } else if sp == "public" {
                    candidates.push((Some("public".to_string()), copy.table.clone()));
                } else {
                    candidates.push((Some(sp.clone()), format!("{sp}.{}", copy.table)));
                }
            }
            candidates.push((Some("public".to_string()), copy.table.clone()));
        }
        for (sql_schema, storage_key) in candidates {
            if let Ok(schema) = catalog.get_table_schema(&storage_key) {
                return Some((sql_schema, storage_key, schema));
            }
        }
        None
    }

    /// Resolve `(effective_sql_schema, catalog_storage_key)` for `COPY FROM STDIN`,
    /// falling back to the statement's literal schema/table if not yet in catalog.
    fn resolve_copy_target_relation(&self, copy: &super::copy::CopyStatement) -> (Option<String>, String) {
        if let Some((sql_schema, storage_key, _)) = self.resolve_copy_target_inner(copy) {
            return (sql_schema, storage_key);
        }
        let storage_key = match copy.schema.as_deref() {
            Some(schema) if schema != "public" => copy.relation_name(),
            _ => copy.table.clone(),
        };
        (copy.schema.clone(), storage_key)
    }

    /// Resolve the effective schema, target table key, and ordered
    /// `(column_name, DataType)` list for `COPY <rel> [(cols)] FROM STDIN`.
    fn resolve_copy_target_columns(
        &self,
        copy: &super::copy::CopyStatement,
    ) -> std::result::Result<(Option<String>, String, Vec<String>, Vec<crate::DataType>), (&'static str, String)> {
        let Some((resolved_schema, resolved_key, table_schema)) = self.resolve_copy_target_inner(copy) else {
            return Err(("42P01", format!("relation \"{}\" does not exist", copy.relation_name())));
        };

        if copy.columns.is_empty() {
            let names = table_schema.columns.iter().map(|c| c.name.clone()).collect();
            let types = table_schema.columns.iter().map(|c| c.data_type.clone()).collect();
            return Ok((resolved_schema, resolved_key, names, types));
        }

        let mut names = Vec::with_capacity(copy.columns.len());
        let mut types = Vec::with_capacity(copy.columns.len());
        for wanted in &copy.columns {
            let Some(col) = table_schema.columns.iter().find(|c| c.name == *wanted) else {
                return Err((
                    "42703",
                    format!(
                        "column \"{wanted}\" of relation \"{}\" does not exist",
                        copy.relation_name()
                    ),
                ));
            };
            names.push(col.name.clone());
            types.push(col.data_type.clone());
        }
        Ok((resolved_schema, resolved_key, names, types))
    }

    /// Do the rows of this COPY give a `GENERATED ALWAYS` column its value? COPY
    /// stores it; the INSERT a COPY falls back to has to say so.
    fn copy_gives_always_column(&self, copy: &super::copy::CopyStatement) -> bool {
        let Ok((_, table, names, _)) = self.resolve_copy_target_columns(copy) else {
            return false;
        };
        let catalog = self.database.storage.catalog();
        let Ok(schema) = catalog.get_table_schema(&table) else {
            return false;
        };
        crate::serial_columns::always_columns(&catalog, &table, &schema).is_ok_and(|always| {
            names
                .iter()
                .any(|name| always.iter().any(|column| column.eq_ignore_ascii_case(name)))
        })
    }

    /// `COPY ... FROM STDIN WITH (FORMAT binary)` wire state machine.
    async fn handle_copy_binary_from_stdin(&mut self, copy: super::copy::CopyStatement) -> Result<()> {
        let (resolved_schema, resolved_rel, col_names, col_types) = match self.resolve_copy_target_columns(&copy) {
            Ok(v) => v,
            Err((code, msg)) => return self.send_error("ERROR", code, &msg, None, None).await,
        };

        if let Some(Err(e)) =
            self.database
                .copy_bulk_insert_for_session(self.session_id, &resolved_rel, &col_names, &[])
        {
            if crate::privileges::gate::is_permission_error(&e) {
                return self.send_error("ERROR", "42501", &e.to_string(), None, None).await;
            }
        }

        let ncols = col_types.len();
        self.send_message(BackendMessage::CopyInResponse {
            overall_format: 1,
            column_formats: vec![1i16; ncols],
        })
        .await?;
        self.flush().await?;

        const STREAM_BATCH_ROWS: usize = 32_768;
        const STREAM_BATCH_BYTES: usize = 16 * 1024 * 1024;

        let max_buffered_rows = self.database.copy_max_buffered_rows();
        let max_record_bytes = self.database.copy_max_record_bytes();
        let batch_row_limit = if max_buffered_rows == 0 {
            STREAM_BATCH_ROWS
        } else {
            max_buffered_rows.min(STREAM_BATCH_ROWS)
        };
        let mut decoder = super::copy_binary::BinaryCopyDecoder::new(col_types, max_buffered_rows, max_record_bytes);
        let quoted_rel = super::copy::quote_relation(resolved_schema.as_deref(), &copy.table);
        let overriding = self.copy_gives_always_column(&copy);
        let copy_owns_txn = !self.database.session_in_transaction(self.session_id);
        let mut txn_started = false;
        let mut total_inserted: usize = 0;
        let mut stream_err: Option<Error> = None;
        let mut client_fail: Option<String> = None;
        let mut cancelled = false;

        loop {
            let next_msg = if self.buffer.is_empty() {
                match tokio::time::timeout(std::time::Duration::from_millis(25), self.read_message()).await {
                    Ok(res) => res?,
                    Err(_elapsed) => {
                        if cancelled || self.take_cancel_flag() {
                            self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
                            return self
                                .send_error("ERROR", "57014", "canceling statement due to user request", None, None)
                                .await;
                        }
                        continue;
                    }
                }
            } else {
                self.read_message().await?
            };
            match next_msg {
                Some(FrontendMessage::CopyData(chunk)) => {
                    if !cancelled && self.take_cancel_flag() {
                        cancelled = true;
                    }
                    if !cancelled && stream_err.is_none() && decoder.error().is_none() {
                        {
                            let _cps = crate::copy_phase_stats::time(crate::copy_phase_stats::Phase::Decode, 0);
                            decoder.push(&chunk);
                        }
                        if decoder.error().is_none()
                            && (decoder.buffered_rows() >= batch_row_limit
                                || decoder.buffered_bytes() >= STREAM_BATCH_BYTES)
                        {
                            let batch = decoder.take_buffered_rows();
                            if !batch.is_empty() {
                                if copy_owns_txn && !txn_started {
                                    if let Err(e) = self.database.begin_transaction_for_session(self.session_id) {
                                        stream_err = Some(e);
                                        continue;
                                    }
                                    txn_started = true;
                                }
                                match crate::runtime_offload::offload_statement(|| {
                                    self.apply_copy_binary_batch_in_open_txn(&quoted_rel, &col_names, overriding, &batch)
                                })? {
                                    Ok(n) => total_inserted = total_inserted.saturating_add(n),
                                    Err(e) => {
                                        self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
                                        txn_started = false;
                                        stream_err = Some(e);
                                    }
                                }
                            }
                        }
                    }
                }
                Some(FrontendMessage::CopyDone) => break,
                Some(FrontendMessage::CopyFail(msg)) => {
                    client_fail = Some(msg);
                    break;
                }
                None | Some(FrontendMessage::Terminate) => {
                    self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
                    return Ok(());
                }
                Some(FrontendMessage::Flush | FrontendMessage::Sync) => continue,
                Some(_) => {
                    self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
                    return self
                        .send_error(
                            "ERROR",
                            "08P01",
                            "unexpected message during COPY FROM STDIN",
                            None,
                            None,
                        )
                        .await;
                }
            }
        }

        if let Some(msg) = client_fail {
            self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
            return self
                .send_error("ERROR", "57014", &format!("COPY from stdin failed: {msg}"), None, None)
                .await;
        }
        if cancelled || self.take_cancel_flag() {
            self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
            return self
                .send_error("ERROR", "57014", "canceling statement due to user request", None, None)
                .await;
        }

        let decoded_rows = match decoder.finish() {
            Ok(rows) => rows,
            Err(cb_err) => {
                self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
                return self.send_error("ERROR", cb_err.code, &cb_err.message, None, None).await;
            }
        };

        if let Some(e) = stream_err {
            self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
            let code = sqlstate_for_error(&e);
            return self
                .send_error_for_query_with_sql(
                    &Error::sql_state(code, format!("COPY insert failed: {e}")),
                    false,
                    Some(&format!("INSERT INTO {quoted_rel}")),
                )
                .await;
        }

        let finish_res = (|| -> Result<std::result::Result<usize, Error>> {
            if !decoded_rows.is_empty() {
                if copy_owns_txn && !txn_started {
                    self.database.begin_transaction_for_session(self.session_id)?;
                    txn_started = true;
                }
                match crate::runtime_offload::offload_statement(|| {
                    self.apply_copy_binary_batch_in_open_txn(&quoted_rel, &col_names, overriding, &decoded_rows)
                })? {
                    Ok(n) => total_inserted = total_inserted.saturating_add(n),
                    Err(e) => {
                        self.cleanup_failed_copy_txn(copy_owns_txn, txn_started);
                        return Ok(Err(e));
                    }
                }
            }
            if copy_owns_txn && txn_started {
                if let Err(e) = self.database.commit_transaction_for_session(self.session_id) {
                    self.cleanup_failed_copy_txn(copy_owns_txn, true);
                    return Ok(Err(e));
                }
            }
            Ok(Ok(total_inserted))
        })()?;

        match finish_res {
            Ok(total) => {
                self.send_command_complete(&format!("COPY {total}")).await?;
                self.send_ready_for_query().await
            }
            Err(e) => {
                let code = sqlstate_for_error(&e);
                self.send_error_for_query_with_sql(
                    &Error::sql_state(code, format!("COPY insert failed: {e}")),
                    false,
                    Some(&format!("INSERT INTO {quoted_rel}")),
                )
                .await
            }
        }
    }

    fn cleanup_failed_copy_txn(&self, copy_owns_txn: bool, txn_started: bool) {
        if copy_owns_txn {
            if txn_started && self.database.session_in_transaction(self.session_id) {
                if let Err(e) = self.database.rollback_transaction_for_session(self.session_id) {
                    tracing::warn!("rolling back a failed streaming COPY transaction failed: {e}");
                }
            }
        } else if self.database.session_in_transaction(self.session_id) {
            self.database.mark_session_transaction_aborted(self.session_id);
        }
    }

    fn apply_copy_binary_batch_in_open_txn(
        &self,
        quoted_rel: &str,
        col_names: &[String],
        overriding: bool,
        rows: &[Vec<Value>],
    ) -> Result<std::result::Result<usize, Error>> {
        let total = rows.len();
        if total == 0 {
            return Ok(Ok(0));
        }
        const BIN_BATCH: usize = 200;
        let _wv = crate::write_volume::stmt_scope(crate::write_volume::StmtClass::Copy);
        for chunk in rows.chunks(BIN_BATCH) {
            if let Some((sql, params)) =
                super::copy_binary::build_parameterized_insert_batch(quoted_rel, col_names, overriding, chunk)
            {
                if let Err(e) = self.database.execute_params_for_session(self.session_id, &sql, &params) {
                    return Ok(Err(e));
                }
            }
        }
        Ok(Ok(total))
    }

    fn apply_copy_batch_in_open_txn(
        &self,
        copy: &super::copy::CopyStatement,
        _fast_table: &str,
        rows: Vec<Vec<Option<String>>>,
        omit_rows_kv_when_unneeded: bool,
        is_continuation_batch: bool,
    ) -> Result<std::result::Result<(usize, bool), Error>> {
        let total = rows.len();
        if total == 0 {
            return Ok(Ok((0, is_continuation_batch)));
        }
        let (resolved_schema, resolved_fast_table) = self.resolve_copy_target_relation(copy);
        let rows = match self.database.copy_bulk_insert_in_session_txn_streaming(
            self.session_id,
            &resolved_fast_table,
            &copy.columns,
            rows,
            omit_rows_kv_when_unneeded,
            is_continuation_batch,
        ) {
            Ok(Ok(_)) => return Ok(Ok((total, true))),
            Ok(Err(e)) => return Ok(Err(e)),
            Err(rows) => rows,
        };

        const BATCH: usize = 500;
        let _wv = crate::write_volume::stmt_scope(crate::write_volume::StmtClass::Copy);
        let build_insert = if self.copy_gives_always_column(copy) {
            super::copy::build_overriding_insert_sql_for_relation
        } else {
            super::copy::build_insert_sql_for_relation
        };
        for chunk in rows.chunks(BATCH) {
            if let Some(sql) = build_insert(
                resolved_schema.as_deref(),
                &copy.table,
                &copy.columns,
                chunk,
            ) {
                if let Err(e) = self.database.execute_for_session(self.session_id, &sql) {
                    return Ok(Err(e));
                }
            }
        }
        Ok(Ok((total, false)))
    }

    /// COPY ... TO STDOUT (text, CSV, or binary format) — runs either
    /// `SELECT <cols> FROM <rel>` or `COPY (<query>) TO STDOUT` and streams
    /// each row as a `CopyData` frame.
    async fn handle_copy_to_stdout(&mut self, copy: &super::copy::CopyStatement) -> Result<()> {
        if self.take_cancel_flag() {
            return self
                .send_error("ERROR", "57014", "canceling statement due to user request", None, None)
                .await;
        }
        let sql = if let Some(q) = &copy.query {
            pg_rewrite_table_shorthand(&pg_rewrite_empty_projection(q))
        } else {
            let cols_sql = if copy.columns.is_empty() {
                "*".to_string()
            } else {
                copy.columns
                    .iter()
                    .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            format!("SELECT {} FROM {}", cols_sql, copy.quoted_relation())
        };
        let (rows, plan_schema) = match self.database.query_with_schema_for_session(self.session_id, &sql) {
            Ok(r) => r,
            Err(e) => {
                return self
                    .send_error(
                        "ERROR",
                        sqlstate_for_error(&e),
                        &format!("COPY TO STDOUT failed: {e}"),
                        None,
                        None,
                    )
                    .await;
            }
        };
        let schema = if copy.query.is_some() {
            Self::result_schema_for_rows(&plan_schema, &rows).into_owned()
        } else {
            plan_schema.as_ref().clone()
        };
        let ncols = schema.columns.len();
        let total = rows.len();

        if copy.format == super::copy::CopyFormat::Binary {
            let codecs = super::copy_binary::binary_output_codecs(&schema);
            self.send_message(BackendMessage::CopyOutResponse {
                overall_format: 1,
                column_formats: vec![1i16; ncols],
            })
            .await?;
            self.send_message(BackendMessage::CopyData(super::copy_binary::encode_binary_header()))
                .await?;
            for row in &rows {
                if self.take_cancel_flag() {
                    return self
                        .send_error("ERROR", "57014", "canceling statement due to user request", None, None)
                        .await;
                }
                let tuple_bytes = match super::copy_binary::encode_binary_tuple(row, &codecs) {
                    Ok(b) => b,
                    Err(e) => {
                        return self
                            .send_error("ERROR", sqlstate_for_error(&e), &e.to_string(), None, None)
                            .await;
                    }
                };
                self.send_message(BackendMessage::CopyData(tuple_bytes)).await?;
            }
            self.send_message(BackendMessage::CopyData(super::copy_binary::encode_binary_trailer()))
                .await?;
            self.send_message(BackendMessage::CopyDone).await?;
            self.send_command_complete(&format!("COPY {total}")).await?;
            return self.send_ready_for_query().await;
        }

        let ts_columns: Vec<bool> = schema
            .columns
            .iter()
            .map(|c| matches!(c.data_type, crate::DataType::TsVector | crate::DataType::TsQuery))
            .collect();
        let any_ts_column = ts_columns.iter().any(|is_ts| *is_ts);
        let text_plan = super::codec::wire_plan(&schema, &[]);
        let nondefault_wf = self.session_wire_format_if_nondefault();
        self.send_message(BackendMessage::CopyOutResponse {
            overall_format: 0,
            column_formats: vec![0i16; ncols],
        })
        .await?;
        if copy.header {
            let names: Vec<Option<Vec<u8>>> = schema
                .columns
                .iter()
                .map(|c| Some(c.name.clone().into_bytes()))
                .collect();
            let line = if copy.format == super::copy::CopyFormat::Csv {
                super::copy::encode_csv_row(&names)
            } else {
                super::copy::encode_text_row(&names)
            };
            self.send_message(BackendMessage::CopyData(line)).await?;
        }
        for row in &rows {
            if self.take_cancel_flag() {
                return self
                    .send_error("ERROR", "57014", "canceling statement due to user request", None, None)
                    .await;
            }
            // Spec R5.2: the same rule as a DataRow.
            if row.values.len() != ncols {
                return Err(crate::storage::row_shape::refuse_mismatched_row(
                    row.values.len(),
                    ncols,
                ));
            }
            let mut fields = if let Some(ref wf) = nondefault_wf {
                row.values
                    .iter()
                    .enumerate()
                    .map(|(idx, val)| super::wire_format::format_value_text_with_settings(val, text_plan.get(idx), wf))
                    .collect()
            } else {
                tuple_to_pg_values(row)
            };
            if any_ts_column {
                for (index, value) in row.values.iter().enumerate() {
                    if !matches!(ts_columns.get(index), Some(true)) || !matches!(value, Value::Json(_)) {
                        continue;
                    }
                    if let Some(field) = fields.get_mut(index) {
                        *field = Some(crate::sql::evaluator::fts_value_to_pg_text(value).into_bytes());
                    }
                }
            }
            let line = if copy.format == super::copy::CopyFormat::Csv {
                super::copy::encode_csv_row(&fields)
            } else {
                super::copy::encode_text_row(&fields)
            };
            self.send_message(BackendMessage::CopyData(line)).await?;
        }
        self.send_message(BackendMessage::CopyDone).await?;
        self.send_command_complete(&format!("COPY {total}")).await?;
        self.send_ready_for_query().await
    }

    pub(super) async fn send_message(&mut self, msg: BackendMessage) -> Result<()> {
        self.write_buf.clear();
        msg.encode(&mut self.write_buf);
        self.stream
            .write_all(&self.write_buf)
            .await
            .map_err(|e| Error::network(format!("Failed to send message: {}", e)))?;
        Ok(())
    }

    /// Encode a DataRow directly from a Tuple, avoiding intermediate Vec allocations.
    /// Uses length-prefix backpatching: writes placeholder, encodes values, then patches the length.
    ///
    /// `plan` (see `codec::wire_plan`) is consulted for the per-column TEXT
    /// form only where a declared type changes it — today the `timestamptz`
    /// zone suffix; every other arm is the value's natural rendering.
    #[allow(clippy::indexing_slicing)] // length_pos and count_pos are set by us, always valid
    pub(super) fn encode_data_row_direct(&mut self, tuple: &Tuple, plan: &[super::codec::ColumnCodec]) {
        self.write_buf.put_u8(b'D');

        // Reserve space for message length (4 bytes) — will be backpatched
        let length_pos = self.write_buf.len();
        self.write_buf.put_i32(0);

        // Column count
        self.write_buf.put_i16(tuple.values.len() as i16);

        // Encode each value directly into the buffer
        let mut itoa_buf = itoa::Buffer::new();
        let mut ryu_buf = ryu::Buffer::new();
        for (index, val) in tuple.values.iter().enumerate() {
            match val {
                Value::Null => {
                    self.write_buf.put_i32(-1);
                }
                Value::Boolean(b) => {
                    self.write_buf.put_i32(1);
                    self.write_buf.put_u8(if *b { b't' } else { b'f' });
                }
                Value::Int2(i) => {
                    let s = itoa_buf.format(*i);
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::Int4(i) => {
                    let s = itoa_buf.format(*i);
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::Int8(i) => {
                    let s = itoa_buf.format(*i);
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::Float4(f) => {
                    let s = ryu_buf.format(*f);
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::Float8(f) => {
                    let s = ryu_buf.format(*f);
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::String(s) => {
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::Bytes(b) => {
                    // bytea text format is `\x<hex>` (PostgreSQL bytea_output=hex).
                    // Raw bytes here make libpq/psycopg2 un-escape the field and
                    // drop any 0x5C (backslash) byte — see tuple_to_pg_values.
                    let hex = hex::encode(b);
                    self.write_buf.put_i32((2 + hex.len()) as i32);
                    self.write_buf.put_slice(b"\\x");
                    self.write_buf.put_slice(hex.as_bytes());
                }
                Value::Json(j) => {
                    // HDB-002: a column DECLARED tsvector/tsquery prints in
                    // PostgreSQL's quoted-lexeme form; a json/jsonb one keeps
                    // the JSON text byte-for-byte as before.
                    let s = if is_declared_ts_column(plan.get(index).map(|c| &c.data_type)) {
                        crate::sql::evaluator::fts_value_to_pg_text(val)
                    } else {
                        j.to_string()
                    };
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::Numeric(n) => {
                    self.write_buf.put_i32(n.len() as i32);
                    self.write_buf.put_slice(n.as_bytes());
                }
                Value::Uuid(u) => {
                    let s = u.to_string();
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::Timestamp(ts) => {
                    // PG wire format: space separator, microsecond
                    // precision, no trailing zone. rfc3339 nanosecond
                    // output (9 fractional digits) crashes psycopg
                    // ("timestamp too large (after year 10K)") and
                    // makes drizzle-orm's timestamp parser return null.
                    // A column DECLARED `timestamptz` (advertised 1184)
                    // additionally carries the session zone offset, exactly
                    // as PostgreSQL renders it under TimeZone=UTC (GH#23).
                    let s = ts.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f").to_string();
                    let suffix = timestamptz_suffix(plan, index);
                    self.write_buf.put_i32((s.len() + suffix.len()) as i32);
                    self.write_buf.put_slice(s.as_bytes());
                    self.write_buf.put_slice(suffix.as_bytes());
                }
                Value::Date(d) => {
                    let s = d.format("%Y-%m-%d").to_string();
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::Time(t) => {
                    // Microsecond precision — same reason as Timestamp.
                    let s = t.format("%H:%M:%S%.6f").to_string();
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::Interval(micros) => {
                    let total_secs = micros / 1_000_000;
                    let days = total_secs / 86400;
                    let hours = (total_secs % 86400) / 3600;
                    let mins = (total_secs % 3600) / 60;
                    let secs = total_secs % 60;
                    let s = if days > 0 {
                        format!("{} days {:02}:{:02}:{:02}", days, hours, mins, secs)
                    } else {
                        format!("{:02}:{:02}:{:02}", hours, mins, secs)
                    };
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::Array(arr) => {
                    let s = super::wire_types::array_text(arr);
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::Vector(v) => {
                    // pgvector text format: [1.0,2.0,3.0]. Through v4.29.0 this
                    // printed the PostgreSQL ARRAY form {1.0,2.0,3.0}, which no
                    // SQL-side vector parser in this engine accepted back — a
                    // value read from a SELECT could not be pasted into a WHERE.
                    // Reserve length slot, write content, backpatch
                    let val_length_pos = self.write_buf.len();
                    self.write_buf.put_i32(0);
                    self.write_buf.put_u8(b'[');
                    for (i, x) in v.iter().enumerate() {
                        if i > 0 {
                            self.write_buf.put_u8(b',');
                        }
                        let s = ryu_buf.format(*x);
                        self.write_buf.put_slice(s.as_bytes());
                    }
                    self.write_buf.put_u8(b']');
                    let val_len = (self.write_buf.len() - val_length_pos - 4) as i32;
                    self.write_buf[val_length_pos..val_length_pos + 4].copy_from_slice(&val_len.to_be_bytes());
                }
                Value::DictRef { dict_id } => {
                    let s = itoa_buf.format(*dict_id);
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::CasRef { hash } => {
                    let s = hex::encode(hash);
                    self.write_buf.put_i32(s.len() as i32);
                    self.write_buf.put_slice(s.as_bytes());
                }
                Value::ColumnarRef => {
                    self.write_buf.put_i32(10);
                    self.write_buf.put_slice(b"<columnar>");
                }
                Value::PgScalar(s) => {
                    let text = s.0.to_pg_text();
                    self.write_buf.put_i32(text.len() as i32);
                    self.write_buf.put_slice(text.as_bytes());
                }
            }
        }

        // Backpatch the message length (excludes the type byte, includes itself)
        let msg_len = (self.write_buf.len() - length_pos) as i32;
        self.write_buf[length_pos..length_pos + 4].copy_from_slice(&msg_len.to_be_bytes());
    }

    /// Flush all buffered writes to the client.
    pub(super) async fn flush(&mut self) -> Result<()> {
        self.stream
            .flush()
            .await
            .map_err(|e| Error::network(format!("Failed to flush stream: {}", e)))
    }

    /// Write `self.write_buf` directly via [`WireStreamIo`] (skipping `BufWriter` copy
    /// and syscall flush when non-blocking `try_write` drains the entire frame).
    #[inline]
    pub(super) async fn write_buf_and_flush(&mut self) -> Result<()> {
        self.stream
            .write_frame_and_flush(&self.write_buf)
            .await
            .map_err(|e| Error::network(format!("Failed to send message: {e}")))
    }

    /// Send authentication OK
    async fn send_auth_ok(&mut self) -> Result<()> {
        self.send_message(BackendMessage::Authentication(AuthenticationMessage::Ok))
            .await
    }

    /// Send parameter status
    async fn send_parameter_status(&mut self, name: &str, value: &str) -> Result<()> {
        self.send_message(BackendMessage::ParameterStatus {
            name: name.to_string(),
            value: value.to_string(),
        })
        .await
    }

    fn encode_reset_parameter_statuses(&mut self) {
        const RESET_PARAMS: [(&str, &str); 6] = [
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO, MDY"),
            ("TimeZone", "UTC"),
            ("IntervalStyle", "postgres"),
            ("application_name", ""),
            ("helios.fast_autocommit", "off"),
        ];
        for (name, value) in RESET_PARAMS {
            BackendMessage::ParameterStatus {
                name: name.to_string(),
                value: value.to_string(),
            }
            .encode(&mut self.write_buf);
        }
    }

    async fn send_reset_parameter_statuses(&mut self) -> Result<()> {
        self.write_buf.clear();
        self.encode_reset_parameter_statuses();
        self.stream
            .write_all(&self.write_buf)
            .await
            .map_err(|e| Error::network(format!("Failed to send parameter statuses: {e}")))?;
        self.write_buf.clear();
        Ok(())
    }

    async fn send_reset_parameter_statuses_and_complete(&mut self, tag: &str) -> Result<()> {
        if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
            return Err(Error::transaction(unconfirmed));
        }
        self.write_buf.clear();
        self.encode_reset_parameter_statuses();
        for notice in self.database.take_statement_notices(self.session_id) {
            BackendMessage::NoticeResponse {
                severity: notice.severity,
                code: notice.code,
                message: notice.message,
            }
            .encode(&mut self.write_buf);
        }
        BackendMessage::CommandComplete { tag: tag.to_string() }.encode(&mut self.write_buf);
        self.stream
            .write_all(&self.write_buf)
            .await
            .map_err(|e| Error::network(format!("Failed to write response batch: {e}")))?;
        self.write_buf.clear();
        Ok(())
    }

    /// Send ready for query (flushes all buffered writes)
    /// Handle `DO $$ … END $$ ;` blocks. A body of plain SQL statements
    /// (the Drizzle / Prisma migration pattern) runs statement by
    /// statement; a body with declarations or control flow goes to the
    /// engine's PL/pgSQL interpreter as one statement.
    async fn handle_do_block(&mut self, query: &str) -> Result<()> {
        // Extract the body between the first and last `$tag$` delimiters.
        let body = pg_extract_do_block_body(query).unwrap_or("");
        // Strip optional `BEGIN`/`END` wrapper tokens.
        let stripped = pg_strip_begin_end(body.trim());

        // KanttBan #14 (v3.29.0): idempotent EXCEPTION handler. Drizzle
        // wraps every ALTER in
        //   DO $$ BEGIN <stmt>; EXCEPTION WHEN duplicate_object THEN null; END $$;
        // Parse the body into (main, exception_codes); swallow only
        // errors whose message matches the named exception conditions.
        // This is intentionally narrow — full PL/pgSQL control flow
        // still errors via `pg_detect_plpgsql` below.
        let (main_body, exception_codes) = pg_split_exception(stripped);
        let statements = pg_split_sql_respecting_quotes(main_body);
        let dml_exception_block = !exception_codes.is_empty()
            && !statements.is_empty()
            && !statements.iter().any(|s| {
                let t = s.trim_start();
                starts_with_icase(t, "CREATE")
                    || starts_with_icase(t, "ALTER")
                    || starts_with_icase(t, "DROP")
                    || starts_with_icase(t, "TRUNCATE")
            });

        if pg_detect_plpgsql(main_body).is_some() || dml_exception_block {
            // Declarations, IF, loops, RAISE, or DML+EXCEPTION rollback blocks:
            // run through the procedural interpreter under savepoints. Blocks of
            // plain DDL with EXCEPTION (e.g. migration guards) keep the path below.
            self.database.execute_for_session(self.session_id, query)?;
            self.send_command_complete("DO").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        }

        if statements.is_empty() {
            self.send_command_complete("DO").await?;
            self.send_ready_for_query().await?;
            return Ok(());
        }
        let prev = self.suppress_ready_for_query;
        self.suppress_ready_for_query = true;
        for stmt in &statements {
            if let Err(e) = self.database.execute_for_session(self.session_id, stmt) {
                if pg_exception_matches(&exception_codes, &e.to_string()) {
                    tracing::debug!("DO block: caught {:?} via EXCEPTION clause; continuing", e.to_string());
                    // HDB-008: the EXCEPTION clause swallows the error, so the
                    // client never sees an ErrorResponse — but if this session
                    // has an open explicit transaction the engine has already
                    // marked it aborted, and every later statement in the
                    // client's migration would fail 25P02 until COMMIT answered
                    // ROLLBACK. A caught exception is a statement-level
                    // recovery, exactly the MySQL case, so undo the mark here.
                    // ⚠️ Same caveat as the MySQL path: rows the FAILED
                    // statement had already staged before it failed are NOT
                    // discarded — the engine has no per-statement undo point,
                    // so only ROLLBACK / ROLLBACK TO SAVEPOINT removes them.
                    let _ = self.database.clear_session_transaction_failure(self.session_id);
                    continue;
                }
                self.suppress_ready_for_query = prev;
                return Err(e);
            }
        }
        self.suppress_ready_for_query = prev;
        self.send_command_complete("DO").await?;
        self.send_ready_for_query().await?;
        Ok(())
    }

    pub(super) async fn send_ready_for_query(&mut self) -> Result<()> {
        // Multi-statement simple query mode: suppress intra-batch
        // ReadyForQuery so the client sees exactly one at the end.
        if self.suppress_ready_for_query {
            return Ok(());
        }
        // GH#40: PostgreSQL sends pending NotificationResponses just before
        // ReadyForQuery, and never inside a transaction block.
        self.write_pending_notifications().await?;
        // Shard-node contract §11.2: encode changed ParameterStatus frames into
        // `write_buf` right before ReadyForQuery so no extra await point inflates
        // `dispatch_message`'s Future across its many callers.
        self.write_buf.clear();
        self.encode_changed_shard_parameter_status();
        BackendMessage::ReadyForQuery {
            status: self.transaction_status,
        }
        .encode(&mut self.write_buf);
        self.write_buf_and_flush().await
    }

    fn readonly_shard_param_set_error(trimmed: &str) -> Option<String> {
        if let Some(crate::DbSettingStatement::Set { name, .. }) = EmbeddedDatabase::parse_db_setting_statement(trimmed)
        {
            if crate::shard::pins::read_only_param_default(&name).is_some() {
                return Some(format!("parameter \"{name}\" cannot be changed now"));
            }
        }
        None
    }

    async fn send_startup_shard_parameters(&mut self) -> Result<()> {
        let snap = crate::shard::identity::snapshot_identity(&self.database.storage);
        let role_code = self
            .database
            .storage
            .shard_state()
            .role_code
            .load(std::sync::atomic::Ordering::Acquire);
        self.send_parameter_status("hdb_cluster_id", &snap.cluster_id).await?;
        self.send_parameter_status("hdb_shard_id", &snap.shard_id).await?;
        self.send_parameter_status("hdb_node_id", &snap.node_id).await?;
        self.send_parameter_status("hdb_role", snap.role).await?;
        self.send_parameter_status("hdb_authority_epoch", &snap.authority_epoch.to_string())
            .await?;
        self.send_parameter_status("hdb_writable", if snap.writable { "on" } else { "off" })
            .await?;
        self.send_parameter_status("hdb_shard_map_version", &snap.shard_map_version.to_string())
            .await?;
        self.send_parameter_status("hdb_capabilities", &snap.capabilities.join(","))
            .await?;
        self.last_reported_shard_status =
            Some((role_code, snap.authority_epoch, snap.writable, snap.shard_map_version));
        Ok(())
    }

    pub(super) fn encode_changed_shard_parameter_status(&mut self) {
        thread_local! {
            static REFRESH_TICK: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
        }
        let Some((prev_role, prev_epoch, prev_writable, prev_map_ver)) = self.last_reported_shard_status else {
            return;
        };
        let st = self.database.storage.shard_state();
        let should_refresh = REFRESH_TICK.with(|c| {
            let next = c.get().wrapping_add(1) & 63;
            c.set(next);
            next == 1
        });
        if should_refresh {
            st.refresh_if_stale(&self.database.storage);
        }
        let cur_role = st.role_code.load(std::sync::atomic::Ordering::Acquire);
        let cur_epoch = st.authority_epoch.load(std::sync::atomic::Ordering::Acquire);
        let cur_writable = st.writable.load(std::sync::atomic::Ordering::Acquire);
        let cur_map_ver = st.shard_map_version.load(std::sync::atomic::Ordering::Acquire);
        if (cur_role, cur_epoch, cur_writable, cur_map_ver) == (prev_role, prev_epoch, prev_writable, prev_map_ver) {
            return;
        }
        if cur_role != prev_role {
            let role_str = crate::shard::identity::RoleCode::from_u8(cur_role).as_str();
            BackendMessage::ParameterStatus {
                name: "hdb_role".to_string(),
                value: role_str.to_string(),
            }
            .encode(&mut self.write_buf);
        }
        if cur_epoch != prev_epoch {
            BackendMessage::ParameterStatus {
                name: "hdb_authority_epoch".to_string(),
                value: cur_epoch.to_string(),
            }
            .encode(&mut self.write_buf);
        }
        if cur_writable != prev_writable {
            BackendMessage::ParameterStatus {
                name: "hdb_writable".to_string(),
                value: if cur_writable { "on" } else { "off" }.to_string(),
            }
            .encode(&mut self.write_buf);
        }
        if cur_map_ver != prev_map_ver {
            BackendMessage::ParameterStatus {
                name: "hdb_shard_map_version".to_string(),
                value: cur_map_ver.to_string(),
            }
            .encode(&mut self.write_buf);
        }
        if cur_role != prev_role || cur_writable != prev_writable {
            let hot_standby = crate::standby_posture::in_recovery(Some(self.database.storage.as_ref()));
            BackendMessage::ParameterStatus {
                name: "in_hot_standby".to_string(),
                value: if hot_standby { "on" } else { "off" }.to_string(),
            }
            .encode(&mut self.write_buf);
            let read_only = self.session_is_read_only();
            BackendMessage::ParameterStatus {
                name: "default_transaction_read_only".to_string(),
                value: if read_only { "on" } else { "off" }.to_string(),
            }
            .encode(&mut self.write_buf);
        }
        self.last_reported_shard_status = Some((cur_role, cur_epoch, cur_writable, cur_map_ver));
    }

    /// GH#40: look up this connection's LISTEN mailbox (once per session).
    pub(super) fn attach_notify_mailbox(&mut self) {
        self.notify_mailbox = self
            .database
            .session_backend_pid(self.session_id)
            .ok()
            .and_then(|pid| crate::notify::hub().mailbox(pid));
    }

    #[inline]
    pub(super) fn maybe_attach_notify_mailbox_for_sql(&mut self, sql: &str) {
        if self.notify_mailbox.is_some() {
            return;
        }
        let b = sql.as_bytes();
        if b.windows(6).any(|w| w.eq_ignore_ascii_case(b"listen"))
            || b.windows(4).any(|w| w.eq_ignore_ascii_case(b"call"))
            || b.windows(2).any(|w| w.eq_ignore_ascii_case(b"do"))
        {
            self.attach_notify_mailbox();
        }
    }

    /// GH#40: write every notification waiting for this connection as a
    /// NotificationResponse — outside a transaction block only. One atomic
    /// load when nothing is waiting. Does not flush; says whether it wrote.
    async fn write_pending_notifications(&mut self) -> Result<bool> {
        if self.transaction_status != TransactionStatus::Idle {
            return Ok(false);
        }
        let Some(mailbox) = self.notify_mailbox.as_ref() else {
            return Ok(false);
        };
        let pending = mailbox.take();
        let wrote = !pending.is_empty();
        for notification in pending {
            self.send_message(BackendMessage::NotificationResponse {
                process_id: notification.sender_pid,
                channel: notification.channel,
                payload: notification.payload,
            })
            .await?;
        }
        Ok(wrote)
    }

    /// Encode any waiting LISTEN notifications into `self.write_buf` when outside
    /// a transaction block (single atomic load when empty).
    pub(super) fn encode_pending_notifications_into_write_buf(&mut self) {
        if self.transaction_status != TransactionStatus::Idle {
            return;
        }
        let Some(mailbox) = self.notify_mailbox.as_ref() else {
            return;
        };
        let pending = mailbox.take();
        for notification in pending {
            BackendMessage::NotificationResponse {
                process_id: notification.sender_pid,
                channel: notification.channel,
                payload: notification.payload,
            }
            .encode(&mut self.write_buf);
        }
    }

    /// Send command complete
    /// Drain any notices the engine queued for this session and emit them to the
    /// client as `NoticeResponse`.
    ///
    /// The engine cannot write to the wire, so anything it needs to tell the
    /// client is queued on the session and drained here. Today the only producer
    /// is the SERIALIZABLE policy: a client that asks for a level we serve as
    /// snapshot isolation is told so, naming write skew, rather than being left
    /// to believe it got serializability. Without this drain the warning reaches
    /// only the server log — i.e. everyone except the person who asked.
    #[inline]
    pub(super) fn begin_fast_session_txn(&self) -> Result<()> {
        match &self.session_handles {
            Some(handles) => self
                .database
                .begin_transaction_for_session_with_handles(self.session_id, handles),
            None => self.database.begin_transaction_for_session(self.session_id),
        }
    }

    pub(super) async fn commit_fast_session_txn(&self) -> Result<()> {
        match &self.session_handles {
            Some(handles) => {
                self.database
                    .commit_transaction_for_session_with_handles_async(self.session_id, handles)
                    .await
            }
            None => self.database.commit_transaction_for_session(self.session_id),
        }
    }

    pub(super) async fn emit_pending_session_notices(&mut self) -> Result<()> {
        if !self.database.has_session_notices(self.session_id) {
            return Ok(());
        }
        for notice in self.database.take_session_notices(self.session_id) {
            self.send_message(BackendMessage::NoticeResponse {
                severity: notice.severity,
                code: notice.code,
                message: notice.message,
            })
            .await?;
        }
        Ok(())
    }

    pub(super) async fn send_command_complete(&mut self, tag: &str) -> Result<()> {
        // Spec P2.1: a statement whose commit its standbys did not confirm
        // under `sync_timeout_action = "fail"` ends with that error instead of
        // its CommandComplete. The commit itself stands (it is durable here).
        if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
            return Err(Error::transaction(unconfirmed));
        }
        // v07.3: notices the engine raised for this statement (the
        // partitioning WARNING) go out before its CommandComplete, on the
        // simple and the extended protocol alike.
        for notice in self.database.take_statement_notices(self.session_id) {
            self.send_message(BackendMessage::NoticeResponse {
                severity: notice.severity,
                code: notice.code,
                message: notice.message,
            })
            .await?;
        }
        self.send_message(BackendMessage::CommandComplete { tag: tag.to_string() })
            .await
    }

    pub(super) async fn send_command_complete_and_ready(&mut self, tag: &str) -> Result<()> {
        self.send_command_complete_and_ready_with_close(tag, false).await
    }

    /// Encode an optional `CloseComplete`, `CommandComplete(tag)`, and `ReadyForQuery`
    /// into a single flushed frame on the connection writer.
    pub(super) async fn send_command_complete_and_ready_with_close(
        &mut self,
        tag: &str,
        had_close: bool,
    ) -> Result<()> {
        if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
            return Err(Error::transaction(unconfirmed));
        }
        if !self.suppress_ready_for_query && !crate::session::scoped::statement_notices_pending() {
            let frame_len = 4usize.saturating_add(tag.len()).saturating_add(1);
            if let Ok(frame_len_i32) = i32::try_from(frame_len) {
                self.write_buf.clear();
                if had_close {
                    self.write_buf.extend_from_slice(b"3\x00\x00\x00\x04");
                }
                self.write_buf.put_u8(BackendMessageType::CommandComplete as u8);
                self.write_buf.put_i32(frame_len_i32);
                self.write_buf.extend_from_slice(tag.as_bytes());
                self.write_buf.put_u8(0);
                self.encode_pending_notifications_into_write_buf();
                self.encode_changed_shard_parameter_status();
                self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                self.write_buf.put_i32(5);
                self.write_buf.put_u8(self.transaction_status as u8);
                return self.write_buf_and_flush().await;
            }
        }
        if had_close {
            self.send_message(BackendMessage::CloseComplete).await?;
        }
        self.send_command_complete(tag).await?;
        self.send_ready_for_query().await
    }

    /// Encode a single 1-column text `DataRow` + `CommandComplete` directly into
    /// `write_buf` in one write (used by extended `SHOW <param>`).
    pub(super) async fn send_single_text_row_and_complete(&mut self, value: &str, tag: &str) -> Result<()> {
        if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
            return Err(Error::transaction(unconfirmed));
        }
        let val_bytes = value.as_bytes();
        if let (Ok(val_len), Ok(row_len), Ok(cmd_len)) = (
            i32::try_from(val_bytes.len()),
            i32::try_from(10usize.saturating_add(val_bytes.len())),
            i32::try_from(4usize.saturating_add(tag.len()).saturating_add(1)),
        ) {
            if !crate::session::scoped::statement_notices_pending() {
                self.write_buf.clear();
                self.write_buf.put_u8(b'D');
                self.write_buf.put_i32(row_len);
                self.write_buf.put_i16(1);
                self.write_buf.put_i32(val_len);
                self.write_buf.extend_from_slice(val_bytes);
                self.write_buf.put_u8(BackendMessageType::CommandComplete as u8);
                self.write_buf.put_i32(cmd_len);
                self.write_buf.extend_from_slice(tag.as_bytes());
                self.write_buf.put_u8(0);
                self.stream
                    .write_all(&self.write_buf)
                    .await
                    .map_err(|e| Error::network(format!("Failed to send message: {}", e)))?;
                return Ok(());
            }
        }
        let schema = Schema::new(vec![crate::Column::new("value", crate::DataType::Text)]);
        let rows = [Tuple::new(vec![Value::String(value.to_string())])];
        let plan = super::codec::wire_plan(&schema, &[]);
        self.send_data_rows_with_formats(&rows, &plan).await?;
        self.send_command_complete(tag).await
    }

    /// Send error response (ErrorResponse only, no trailing ReadyForQuery)
    async fn send_error_message(
        &mut self,
        severity: &str,
        code: &str,
        message: &str,
        detail: Option<String>,
        hint: Option<String>,
    ) -> Result<()> {
        self.send_error_message_from(severity, code, message, detail, hint, None)
            .await
    }

    /// [`Self::send_error_message`] with the `F` / `R` fields of the PostgreSQL
    /// routine that raises the same error.
    async fn send_error_message_from(
        &mut self,
        severity: &str,
        code: &str,
        message: &str,
        detail: Option<String>,
        hint: Option<String>,
        source: Option<(&'static str, &'static str)>,
    ) -> Result<()> {
        self.send_error_message_full(
            severity, code, message, detail, hint, None, None, None, None, None, source,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_error_message_full(
        &mut self,
        severity: &str,
        code: &str,
        message: &str,
        detail: Option<String>,
        hint: Option<String>,
        position: Option<i32>,
        schema_name: Option<String>,
        table_name: Option<String>,
        column_name: Option<String>,
        constraint_name: Option<String>,
        source: Option<(&'static str, &'static str)>,
    ) -> Result<()> {
        self.statement_error_reported = true;
        code.clone_into(&mut self.last_error_code);
        self.send_message(BackendMessage::ErrorResponse {
            severity: severity.to_string(),
            code: code.to_string(),
            message: message.to_string(),
            detail,
            hint,
            position,
            schema_name,
            table_name,
            column_name,
            constraint_name,
            source,
        })
        .await
    }

    /// HDB-004: the simple-query `25P02` answer for a statement issued inside
    /// an aborted transaction block. Shared by the generic guard in
    /// `handle_single_query` and by the COPY dispatch, which runs before it.
    async fn send_failed_transaction_error(&mut self) -> Result<()> {
        self.send_error(
            "ERROR",
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
            None,
            Some("Use ROLLBACK to clear the failed transaction state".to_string()),
        )
        .await
    }

    /// Send error response followed by ReadyForQuery (simple-query path)
    async fn send_error(
        &mut self,
        severity: &str,
        code: &str,
        message: &str,
        detail: Option<String>,
        hint: Option<String>,
    ) -> Result<()> {
        self.mark_transaction_failed_after_error();
        self.send_error_message(severity, code, message, detail, hint).await?;
        self.send_ready_for_query().await
    }

    async fn send_error_for_query(&mut self, error: &Error, wait_for_sync: bool) -> Result<()> {
        self.send_error_for_query_with_sql(error, wait_for_sync, None).await
    }

    pub(super) async fn send_error_for_query_with_sql(
        &mut self,
        error: &Error,
        wait_for_sync: bool,
        stmt_sql: Option<&str>,
    ) -> Result<()> {
        let code = sqlstate_for_error(error);
        if code == crate::network::protocol::sqlstate::ADMIN_SHUTDOWN {
            self.owe_termination(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE.to_string());
            return Ok(());
        }
        self.mark_transaction_failed_after_error();
        self.suppress_ready_for_query = false;
        let (detail, hint) = detail_hint_for_error(code, error);
        let (mut schema_name, mut table_name) = match error.serialization_table() {
            Some(qualified) => match qualified.split_once('.') {
                Some((s, t)) => (Some(s.to_string()), Some(t.to_string())),
                None => (Some("public".to_string()), Some(qualified.to_string())),
            },
            None => (None, None),
        };
        let message = error.to_string();
        let (message, mut detail, source) = match cached_plan_error_fields(&message) {
            Some(cached_plan) => (cached_plan.message, cached_plan.detail, cached_plan.source),
            None => (message, detail, None),
        };
        let default_schema = self
            .database
            .session_search_path(self.session_id)
            .ok()
            .and_then(|sp| sp.into_iter().next())
            .unwrap_or_else(|| "public".to_string());
        let extra = extract_structured_error_fields(code, &message, stmt_sql, &default_schema);
        if schema_name.is_none() {
            schema_name = extra.schema_name;
        }
        if table_name.is_none() {
            table_name = extra.table_name;
        }
        if detail.is_none() {
            detail = extra.detail;
        }
        if wait_for_sync {
            self.send_error_message_full(
                "ERROR",
                code,
                &message,
                detail,
                hint,
                extra.position,
                schema_name,
                table_name,
                extra.column_name,
                extra.constraint_name,
                source,
            )
            .await?;
            self.flush().await
        } else {
            self.send_error_message_full(
                "ERROR",
                code,
                &message,
                detail,
                hint,
                extra.position,
                schema_name,
                table_name,
                extra.column_name,
                extra.constraint_name,
                source,
            )
            .await?;
            self.send_ready_for_query().await
        }
    }

    /// Atomically consume any pending cancellation signal (`CancelRequest` or
    /// `SELECT pg_cancel_backend(pid)`) for this connection.
    pub(super) fn take_cancel_flag(&self) -> bool {
        let local_cancelled = self.cancel_requested.as_ref().is_some_and(|f| {
            f.load(std::sync::atomic::Ordering::Acquire) && f.swap(false, std::sync::atomic::Ordering::AcqRel)
        });
        let session_cancelled = if let Some(handles) = &self.session_handles {
            handles.1.take_cancel_request()
        } else {
            self.database
                .session_manager
                .get_session(self.session_id)
                .is_ok_and(|s| s.read().scoped.take_cancel_request())
        };
        local_cancelled || session_cancelled
    }

    pub(super) fn session_wire_format(&self) -> crate::session::scoped::WireFormatSettings {
        if let Some(handles) = &self.session_handles {
            return handles.1.wire_format();
        }
        self.database
            .session_manager
            .get_session(self.session_id)
            .ok()
            .map(|s| s.read().scoped.wire_format())
            .unwrap_or_default()
    }

    pub(super) fn session_wire_format_if_nondefault(&self) -> Option<crate::session::scoped::WireFormatSettings> {
        if let Some(handles) = &self.session_handles {
            return handles.1.wire_format_if_nondefault();
        }
        self.database
            .session_manager
            .get_session(self.session_id)
            .ok()
            .and_then(|s| s.read().scoped.wire_format_if_nondefault())
    }

    fn set_session_wire_format(&self, settings: crate::session::scoped::WireFormatSettings) {
        if let Ok(session_lock) = self.database.session_manager.get_session(self.session_id) {
            session_lock.read().scoped.set_wire_format(settings);
        }
    }

    /// Unified `SHOW <param>` resolver shared by Simple `SHOW`, Extended `Describe`,
    /// and Extended `Execute`.
    pub(super) fn resolve_any_show_parameter(&self, param: &str) -> Result<(String, String)> {
        let param_clean = param.trim().trim_end_matches(';').trim().trim_matches('"');
        let param_lower = param_clean.to_ascii_lowercase();
        if param_lower == "synchronous_commit" {
            let effective = self
                .database
                .session_synchronous_commit_effective(self.session_id)
                .unwrap_or(false);
            return Ok((
                "synchronous_commit".to_string(),
                if effective { "on".to_string() } else { "off".to_string() },
            ));
        }
        if param_lower == "durable_commit" {
            let durable = self.database.storage.config().storage.durable_commit;
            return Ok((
                "durable_commit".to_string(),
                if durable { "on".to_string() } else { "off".to_string() },
            ));
        }
        if param_lower == "result_cache" {
            let effective = self.database.session_result_cache_effective(self.session_id);
            return Ok((
                "result_cache".to_string(),
                if effective { "on".to_string() } else { "off".to_string() },
            ));
        }
        if param_lower == "helios.fast_autocommit" {
            let on = self.database.session_fast_autocommit(self.session_id).unwrap_or(false);
            return Ok((
                "helios.fast_autocommit".to_string(),
                if on { "on".to_string() } else { "off".to_string() },
            ));
        }
        if param_lower == "search_path" {
            let mut path = self.database.session_search_path(self.session_id).unwrap_or_default();
            let val = if path.is_empty() {
                "\"$user\", public".to_string()
            } else {
                if !path.iter().any(|s| s == "public") {
                    path.push("public".to_string());
                }
                path.join(", ")
            };
            return Ok(("search_path".to_string(), val));
        }
        if param_lower.starts_with("hdb_") {
            if let Some(val) = crate::shard::pins::read_only_param_value(&self.database.storage, &param_lower) {
                return Ok((param_lower, val));
            }
        }
        if matches!(
            param_lower.as_str(),
            "datestyle" | "timezone" | "intervalstyle" | "client_encoding"
        ) {
            let wf = self.session_wire_format();
            if let Some(ans) = super::wire_format::show_wire_format_guc(&param_lower, &wf) {
                return Ok(ans);
            }
        }
        self.resolve_session_show_parameter(param_clean)
    }

    fn mark_transaction_failed_after_error(&mut self) {
        if self.transaction_status == TransactionStatus::InTransaction {
            self.transaction_status = TransactionStatus::Failed;
        }
    }

    pub(super) fn rollback_failed_transaction_for_recovery(&mut self) -> Result<()> {
        if self.transaction_status == TransactionStatus::Failed {
            if self.database.session_in_transaction(self.session_id) {
                self.database.rollback_transaction_for_session(self.session_id)?;
            }
            self.transaction_status = TransactionStatus::Idle;
        }
        Ok(())
    }

    pub(super) fn transaction_failed(&self) -> bool {
        self.transaction_status == TransactionStatus::Failed
    }

    pub(super) async fn send_extended_failed_transaction_error(&mut self) -> Result<()> {
        self.suppress_ready_for_query = false;
        self.awaiting_sync_after_error = true;
        self.send_error_message(
            "ERROR",
            "25P02",
            crate::error::IN_FAILED_TRANSACTION_MESSAGE,
            None,
            Some("Use ROLLBACK to clear the failed transaction state".to_string()),
        )
        .await?;
        self.flush().await
    }

    /// SQLite-shaped `PRAGMA table_info(t)` rows.
    ///
    /// One row per column with `(cid, name, type, notnull, dflt_value, pk)` —
    /// the shape sqlite3-driven Python apps (notably token-dashboard's schema
    /// migrators) consume to detect "does this column already exist?".
    fn pragma_table_info(&self, table: &str) -> Result<Vec<Tuple>> {
        let catalog = self.database.storage.catalog();
        let schema = catalog.get_table_schema(table)?;
        let mut rows = Vec::with_capacity(schema.columns.len());
        for (idx, col) in schema.columns.iter().enumerate() {
            rows.push(Tuple::new(vec![
                Value::Int4(idx as i32),
                Value::String(col.name.clone()),
                Value::String(format!("{:?}", col.data_type).to_uppercase()),
                Value::Int4(if col.nullable { 0 } else { 1 }),
                col.default_expr
                    .as_ref()
                    .map(|d| Value::String(d.clone()))
                    .unwrap_or(Value::Null),
                Value::Int4(if col.primary_key { 1 } else { 0 }),
            ]));
        }
        Ok(rows)
    }

    /// Derive schema for a DML statement with RETURNING clause
    fn derive_returning_schema(&self, sql: &str) -> Result<Schema> {
        let _session_ctx = self.database.session_statement_context_guard(self.session_id)?;
        let _schema_override = self.database.session_schema_override_guard(self.session_id);
        if crate::limited_dml::is_limited(sql) {
            return Ok(self
                .database
                .limited_dml_returning_schema(sql)?
                .unwrap_or_else(|| Schema::new(vec![])));
        }
        let catalog = self.database.storage.catalog();
        // Resolve the RETURNING table against THIS session's `search_path` so the
        // column metadata matches the schema the rows were actually written to.
        let planner = crate::sql::planner::Planner::with_catalog(&catalog)
            .with_sql(sql.to_string())
            .with_current_schema(self.database.session_current_schema(self.session_id).unwrap_or(None))
            .with_search_path(self.database.session_search_path(self.session_id).unwrap_or_default());
        let (statement, _) = self.database.parse_cached(sql)?;
        let plan = planner.statement_to_plan(statement)?;

        // Extract table name and returning items from the plan
        let (table_name, returning_items) = match &plan {
            crate::sql::LogicalPlan::Insert {
                table_name, returning, ..
            }
            | crate::sql::LogicalPlan::InsertSelect {
                table_name, returning, ..
            } => (table_name.as_str(), returning.as_ref()),
            crate::sql::LogicalPlan::Update {
                table_name, returning, ..
            } => (table_name.as_str(), returning.as_ref()),
            crate::sql::LogicalPlan::Delete {
                table_name, returning, ..
            } => (table_name.as_str(), returning.as_ref()),
            _ => return Err(crate::Error::query_execution("Not a DML statement")),
        };

        if let Some(items) = returning_items {
            let (_, table_schema, _) = self.database.resolve_table_or_view_schema(table_name)?;
            crate::EmbeddedDatabase::returning_schema(&table_schema, items)
        } else {
            Ok(Schema::new(vec![]))
        }
    }

    /// Get command tag for a query
    pub(super) fn get_command_tag(&self, query: &str, affected: u64) -> String {
        let trimmed = pg_skip_leading_comments(query.trim()).trim();
        if starts_with_icase(trimmed, "INSERT") || starts_with_icase(trimmed, "REPLACE") {
            format!("INSERT 0 {}", affected)
        } else if starts_with_icase(trimmed, "UPDATE") {
            format!("UPDATE {}", affected)
        } else if starts_with_icase(trimmed, "DELETE") {
            format!("DELETE {}", affected)
        } else if crate::merge_into::is_merge_into(trimmed) {
            format!("MERGE {}", affected)
        } else if starts_with_icase(trimmed, "CREATE TABLE") {
            "CREATE TABLE".to_string()
        } else if starts_with_icase(trimmed, "CREATE SCHEMA") {
            // PostgreSQL replies "CREATE SCHEMA" (no row count) for a bare
            // CREATE SCHEMA and for the multi-element form alike.
            "CREATE SCHEMA".to_string()
        } else if starts_with_icase(trimmed, "DROP TABLE") {
            "DROP TABLE".to_string()
        } else if starts_with_icase(trimmed, "BEGIN PROPOSAL") {
            "BEGIN PROPOSAL".to_string()
        } else if starts_with_icase(trimmed, "PROVE PROPOSAL") {
            "PROVE PROPOSAL".to_string()
        } else if starts_with_icase(trimmed, "PROMOTE PROPOSAL") || starts_with_icase(trimmed, "COMMIT PROPOSAL") {
            "PROPOSAL COMMIT".to_string()
        } else if starts_with_icase(trimmed, "ABORT PROPOSAL")
            || starts_with_icase(trimmed, "ROLLBACK PROPOSAL")
            || starts_with_icase(trimmed, "DROP PROPOSAL")
        {
            "ABORT PROPOSAL".to_string()
        } else if starts_with_icase(trimmed, "REVERT PROPOSAL") {
            "REVERT PROPOSAL".to_string()
        } else if starts_with_icase(trimmed, "CREATE GUARD") || starts_with_icase(trimmed, "CREATE OR REPLACE GUARD") {
            "CREATE GUARD".to_string()
        } else if starts_with_icase(trimmed, "DROP GUARD") {
            "DROP GUARD".to_string()
        } else if starts_with_icase(trimmed, "FORK GYM BATCH") {
            "FORK GYM BATCH".to_string()
        } else if starts_with_icase(trimmed, "DESTROY GYM BATCH") {
            "DESTROY GYM BATCH".to_string()
        } else if starts_with_icase(trimmed, "RACE ") && trimmed.to_ascii_uppercase().contains("PROPOSALS") {
            "RACE PROPOSALS".to_string()
        } else if {
            #[cfg(feature = "oads")]
            {
                let bare_commit = matches!(classify_transaction_control(trimmed), Some(TxnControl::Commit { .. }));
                bare_commit
                    && self.database.oads_runtime.has_active_proposal_sessions()
                    && self
                        .database
                        .session_backend_pid(self.session_id)
                        .ok()
                        .and_then(|pid| self.database.oads_runtime.active_proposal_for_pid(pid))
                        .is_some()
            }
            #[cfg(not(feature = "oads"))]
            {
                false
            }
        } {
            "PROPOSAL COMMIT".to_string()
        } else if starts_with_icase(trimmed, "CREATE INDEX") {
            "CREATE INDEX".to_string()
        } else if starts_with_icase(trimmed, "DROP INDEX") {
            // PostgreSQL replies "DROP INDEX". Before v4.21.0 this fell through
            // to `OK 0`, which is what a client saw for a statement that at the
            // time did not drop anything at all.
            "DROP INDEX".to_string()
        } else if starts_with_icase(trimmed, "ALTER TABLE") {
            // PostgreSQL replies "ALTER TABLE" (no row count) for every ALTER
            // TABLE form, including the Stage-0 ATTACH/DETACH PARTITION no-op.
            "ALTER TABLE".to_string()
        } else if starts_with_icase(trimmed, "ALTER INDEX") {
            "ALTER INDEX".to_string()
        // HC4: PostgreSQL replies with the statement name for role/ACL DDL.
        // These previously fell through to `OK 0`, which made a stored GRANT
        // look identical to the old discard-everything no-op on the wire.
        // `CREATE/ALTER/DROP USER` are rewritten to ROLE before execution, but
        // PostgreSQL still tags them `CREATE ROLE` / `ALTER ROLE` / `DROP ROLE`,
        // so the same tag is correct for both spellings.
        } else if starts_with_icase(trimmed, "COMMENT ON") {
            "COMMENT".to_string()
        } else if starts_with_icase(trimmed, "CREATE DATABASE") && !starts_with_icase(trimmed, "CREATE DATABASE BRANCH")
        {
            "CREATE DATABASE".to_string()
        } else if starts_with_icase(trimmed, "DROP DATABASE") && !starts_with_icase(trimmed, "DROP DATABASE BRANCH") {
            "DROP DATABASE".to_string()
        } else if starts_with_icase(trimmed, "CREATE ROLE") || starts_with_icase(trimmed, "CREATE USER") {
            "CREATE ROLE".to_string()
        } else if starts_with_icase(trimmed, "ALTER ROLE") || starts_with_icase(trimmed, "ALTER USER") {
            "ALTER ROLE".to_string()
        } else if starts_with_icase(trimmed, "DROP ROLE") || starts_with_icase(trimmed, "DROP USER") {
            "DROP ROLE".to_string()
        // GH#40: PostgreSQL tags these with the bare statement name.
        } else if pg_first_word_is(trimmed, "LISTEN") {
            "LISTEN".to_string()
        } else if pg_first_word_is(trimmed, "UNLISTEN") {
            "UNLISTEN".to_string()
        } else if pg_first_word_is(trimmed, "NOTIFY") {
            "NOTIFY".to_string()
        } else if starts_with_icase(trimmed, "GRANT") {
            "GRANT".to_string()
        } else if starts_with_icase(trimmed, "REVOKE") {
            "REVOKE".to_string()
        // 5.0: `CREATE POLICY`, `ALTER POLICY`, `DROP POLICY`.
        } else if let Some(tag) = crate::rls::command::command_tag(trimmed) {
            tag.to_string()
        } else if pg_is_call_statement(trimmed) {
            // PostgreSQL reports procedure invocation with the bare `CALL`
            // tag; the procedure body's affected-row count is not included.
            // SQL permits tabs, newlines and comments around this keyword.
            // Require a token boundary so call-prefixed identifiers do not match.
            "CALL".to_string()
        // HDB-008: the savepoint family. PostgreSQL tags these `SAVEPOINT`,
        // `RELEASE` and — for `ROLLBACK TO [SAVEPOINT] n` — `ROLLBACK`; all
        // three fell through to `OK 0`, which is not a tag any PostgreSQL
        // client has ever seen. `ROLLBACK TO SAVEPOINT` is now the sanctioned
        // way out of an aborted block (the recovery arm in
        // `handle_single_query` sends this tag), so it is the one a driver is
        // most likely to read. The classifier, not a prefix test, decides the
        // last one: `ROLLBACK` on its own is a transaction BOUNDARY and never
        // reaches here.
        } else if matches!(
            classify_transaction_control(trimmed),
            Some(TxnControl::RollbackToSavepoint)
        ) {
            "ROLLBACK".to_string()
        } else if starts_with_icase(trimmed, "SAVEPOINT ") {
            "SAVEPOINT".to_string()
        } else if starts_with_icase(trimmed, "RELEASE ") {
            "RELEASE".to_string()
        // PostgreSQL tags SHOW and SHOW ALL `SHOW`. A SHOW the extended protocol
        // runs through the engine fell through to `OK <rows>`. SHOW BRANCHES is
        // this engine's own statement and keeps its tag.
        } else if pg_first_word_is(trimmed, "SHOW") && !crate::sql::Parser::is_show_branches(trimmed) {
            "SHOW".to_string()
        } else if let Some(tag) = super::command_tags::utility_tag(trimmed) {
            tag
        } else {
            format!("OK {}", affected)
        }
    }

    fn strip_prefix_icase<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
        let head = s.get(..prefix.len())?;
        if head.eq_ignore_ascii_case(prefix) {
            s.get(prefix.len()..)
        } else {
            None
        }
    }

    pub(crate) fn extract_begin_modes(
        sql: &str,
    ) -> std::result::Result<crate::session::isolation::TransactionModes, String> {
        extract_begin_modes_sql(sql)
    }

    /// Resolve a SHOW parameter name to (column_name, value).
    ///
    /// Returns PostgreSQL-compatible values for the parameters this server
    /// knows, and `Err` — PostgreSQL's own `42704 unrecognized configuration
    /// parameter "x"` — for one it does not (sprinter 59b989cf7d7e). The
    /// catch-all used to answer an EMPTY STRING, which is strictly worse than
    /// an error: a client cannot tell "this server has no such setting" from
    /// "the setting is set to nothing", and a pooler or ORM probing an optional
    /// GUC silently reads the empty string as a value. `SHOW` names answered
    /// per connection are intercepted before this by
    /// [`Self::resolve_session_show_parameter`]; every name IN the table below
    /// keeps answering exactly as it did.
    fn resolve_show_parameter(param: &str) -> Result<(String, String)> {
        let param_lower = param.to_lowercase();
        let col = param_lower.clone();
        // v07.1 / v07.2: the fixed compatibility answers (version, encodings,
        // locale, isolation, read-only, hot standby) come from the ONE registry
        // `current_setting()` and `pg_settings` read, so the surfaces agree.
        let canonical = match param_lower.as_str() {
            "transaction isolation level" => "transaction_isolation",
            "time zone" => "timezone",
            other => other,
        };
        if let Some(value) = crate::sql::params::fixed_value(canonical) {
            return Ok((col, value));
        }
        let val = match param_lower.as_str() {
            // `max_connections` is answered by `resolve_session_show_parameter`
            // from the listener's real limit (GH#28) — never a literal.
            "search_path" => "\"$user\", public".to_string(),
            // `transaction_read_only` / `default_transaction_read_only` and
            // `in_hot_standby` are answered by `params::fixed_value` above:
            // libpq's `target_session_attrs=read-write` probes them while
            // choosing a host, and "on" on a standby (or a fenced primary) is
            // what makes it skip one (Spec P1.3, P5.1 §11.E).
            // PostgreSQL's wording, verbatim (guc.c), so a client's own error
            // matching keeps working. `sqlstate_for_query_execution_message`
            // maps it to 42704 undefined_object.
            _ => {
                // Truncated like PostgreSQL truncates an identifier
                // (NAMEDATALEN-1), so the echo of a client-chosen name is
                // bounded. The name came from this connection's own SQL, so it
                // discloses nothing the peer did not already know.
                let shown: String = param_lower.chars().take(63).collect();
                let message = format!("{UNRECOGNIZED_GUC_PREFIX} \"{shown}\"");
                return Err(Error::query_execution(message));
            }
        };
        Ok((col, val))
    }

    /// The `SHOW` names answered per CONNECTION rather than from the static
    /// table: the three timeout GUCs and `max_connections` (GH#28), plus
    /// `session_authorization` and `role` (HDB-009), which depend on who this
    /// connection authenticated as. Returns the lower-cased name when `sql` is
    /// `SHOW <one of them>`.
    pub(super) fn session_show_parameter_name(sql: &str) -> Option<String> {
        let trimmed = sql.trim();
        if !starts_with_icase(trimmed, "SHOW ") {
            return None;
        }
        let name = trimmed
            .get(5..)?
            .trim()
            .trim_end_matches(';')
            .trim()
            .to_ascii_lowercase();
        if matches!(
            name.as_str(),
            "idle_session_timeout"
                | "idle_in_transaction_session_timeout"
                | "authentication_timeout"
                | "max_connections"
                | "session_authorization"
                // sprinter f4f5d450e816: `SHOW application_name` must answer the
                // same per-session value on BOTH protocols; without this the
                // extended path fell through to the params planner.
                | "application_name"
                | "role"
                // sprinter 6bc4a4040eb7 (B1): THIS session's branch, on both
                // protocols.
                | "heliosdb.branch"
                | "transaction_isolation"
                | "transaction isolation level"
                | "default_transaction_isolation"
                | "transaction_read_only"
                | "default_transaction_read_only"
        ) {
            return Some(name);
        }
        // sprinter a3077a3f68d8: every USER-SETTABLE GUC is per-connection state
        // now, so `SHOW statement_timeout` must be answered from THIS session
        // too — on both protocols. It used to reach neither: the static table
        // below has no entry for it, so psql got `42704 unrecognized
        // configuration parameter "statement_timeout"` for a parameter the
        // server very much had.
        //
        // The predicate is `sql::is_user_settable`, which is registered-AND-not-
        // server-level, so an unknown name is still NOT claimed here and still
        // becomes 42704.
        crate::sql::is_user_settable(&name).then_some(name)
    }

    /// GH#28: resolve a `SHOW` parameter to `(column, value)`, answering the
    /// connection-lifetime GUCs from the EFFECTIVE policy (this session's
    /// `SET` override, else the listener's) rendered like PostgreSQL
    /// (`0`, `30s`, `10min`), `authentication_timeout` from the listener
    /// policy and `max_connections` from the limit the listener enforces.
    /// Everything else falls through to [`Self::resolve_show_parameter`],
    /// which is where an unknown name becomes `42704 unrecognized
    /// configuration parameter "x"` (sprinter 59b989cf7d7e) — the `Err` this
    /// returns is rendered as an ErrorResponse by the caller, never as a row
    /// containing an empty string.
    pub(super) fn resolve_session_show_parameter(&self, param: &str) -> Result<(String, String)> {
        let lower = param.trim().to_ascii_lowercase();
        let value = match lower.as_str() {
            "idle_session_timeout" => {
                format_guc_duration_ms(self.effective_timeouts().idle_session_timeout.as_millis() as u64)
            }
            "idle_in_transaction_session_timeout" => format_guc_duration_ms(
                self.effective_timeouts()
                    .idle_in_transaction_session_timeout
                    .as_millis() as u64,
            ),
            "authentication_timeout" => {
                format_guc_duration_ms(self.policy.timeouts.authentication_timeout.as_millis() as u64)
            }
            "max_connections" => self.policy.max_connections.to_string(),
            // Spec P5.1 §11.E: read-only is the truth on a standby, and on a
            // primary a promoted standby fenced — its write gate refuses every
            // write (also when the gate was fenced at open, with no posture to
            // say so: a build without HA, an embedder).
            "transaction_isolation" | "transaction isolation level" => {
                let col = if lower == "transaction isolation level" {
                    "transaction_isolation".to_string()
                } else {
                    lower
                };
                let val = self
                    .database
                    .session_transaction_isolation_pg(self.session_id)
                    .unwrap_or_else(|_| "read committed".to_string());
                return Ok((col, val));
            }
            "default_transaction_isolation" => self
                .database
                .session_default_transaction_isolation_pg(self.session_id)
                .unwrap_or_else(|_| "read committed".to_string()),
            "transaction_read_only" => {
                let ro = self.session_is_read_only()
                    || self
                        .database
                        .session_transaction_read_only(self.session_id)
                        .unwrap_or(false);
                if ro {
                    "on".to_string()
                } else {
                    "off".to_string()
                }
            }
            "default_transaction_read_only" => {
                let ro = self.session_is_read_only()
                    || self
                        .database
                        .session_default_transaction_read_only(self.session_id)
                        .unwrap_or(false);
                if ro {
                    "on".to_string()
                } else {
                    "off".to_string()
                }
            }
            // HDB-009: identity reporting, answered per SESSION. The static
            // table cannot answer these — it has no idea who this connection
            // is — and used to return an empty string for both.
            // `SHOW session_authorization` is what psql's `\conninfo`,
            // SQLAlchemy and Npgsql probe, and it must agree with
            // `current_user`.
            "session_authorization" => self.session_login_identity(),
            // sprinter f4f5d450e816: THIS connection's `application_name` —
            // whether it arrived in the startup packet or from a later `SET`.
            // The static table below cannot answer it (it has no idea who this
            // connection is), exactly like `session_authorization` above.
            "application_name" => self
                .database
                .session_application_name(self.session_id)
                .unwrap_or_default(),
            // PostgreSQL's value when no `SET ROLE` is in effect, which is
            // always here: `SET ROLE` / `SET SESSION AUTHORIZATION` stay
            // REFUSED (0A000, HC4). Identity switching is not implemented, and
            // reporting a switched role would be a security lie.
            "role" => "none".to_string(),
            // sprinter 6bc4a4040eb7 (B1): the branch THIS connection is bound
            // to (`USE BRANCH`, `SET heliosdb.branch`, or the startup packet),
            // `main` when none — the same binding every statement reads.
            "heliosdb.branch" => self
                .database
                .session_branch(self.session_id)
                .unwrap_or_else(|_| "main".to_string()),
            // PQ hybrid TLS: the negotiated key-exchange group for THIS
            // connection (e.g. `X25519MLKEM768` vs classical `X25519`), or
            // empty on a plaintext connection.
            "ssl_key_exchange" => self.tls_kx_group.clone().unwrap_or_default(),
            // THIS session's path, as the simple-query `SHOW search_path` arm
            // renders it (so `SHOW ALL` agrees with it).
            "search_path" => {
                let mut path = self.database.session_search_path(self.session_id).unwrap_or_default();
                if path.is_empty() {
                    "\"$user\", public".to_string()
                } else {
                    if !path.iter().any(|s| s == "public") {
                        path.push("public".to_string());
                    }
                    path.join(", ")
                }
            }
            // sprinter a3077a3f68d8: a user-settable GUC — THIS session's value.
            //
            // The static compatibility table below KEEPS priority for the names
            // it lists (`client_encoding`, `transaction_isolation`, `datestyle`,
            // `timezone`, `transaction_read_only`), deliberately. Those are the
            // handful of registry names whose value this engine does not
            // actually vary: it always speaks UTF8, always reads ISO dates,
            // always runs READ COMMITTED. A `SET client_encoding = 'LATIN1'` is
            // accepted-and-shadowed here exactly as it was before this item, and
            // reporting the shadow back as though it were in force would be a
            // new lie in the unsafe direction — the same reasoning that keeps
            // `SET ROLE` refused rather than acked.
            //
            // Only when the table has no answer at all — `statement_timeout`,
            // `work_mem`, `bulk_load_mode`, the planner switches — does this
            // session's own override (else the server default) answer, instead
            // of the `42704 unrecognized configuration parameter` a stock server
            // would never give for a parameter it has.
            _ => {
                if lower.starts_with("hdb_") {
                    if let Some(val) = crate::shard::pins::read_only_param_value(&self.database.storage, &lower) {
                        return Ok((lower, val));
                    }
                }
                let canonical = match lower.as_str() {
                    "transaction isolation level" => "transaction_isolation",
                    "time zone" => "timezone",
                    other => other,
                };
                if let Some(value) = crate::sql::params::fixed_value(canonical) {
                    return Ok((lower, value));
                }
                if lower == "search_path" {
                    return Ok((lower, "\"$user\", public".to_string()));
                }
                let guc_val = match self.session_handles.as_ref() {
                    Some(handles) => self.database.session_show_guc_with_scoped(&handles.1, &lower),
                    None => self.database.session_show_guc(self.session_id, &lower),
                }
                .or_else(|| self.database.server_show_value(&lower));
                match guc_val {
                    Some(value) => value,
                    None => return Self::resolve_show_parameter(param),
                }
            }
        };
        Ok((lower, value))
    }

    /// v07.2: `SHOW ALL` on the wire — `name, setting, description` for every
    /// parameter the registry lists, each value from the same per-connection
    /// resolver `SHOW <name>` uses, so the two cannot disagree.
    pub(super) fn show_all_result(&self) -> (Schema, Vec<Tuple>) {
        let rows = crate::sql::params::show_all_rows(|name| {
            self.resolve_session_show_parameter(name).ok().map(|(_, value)| value)
        })
        .into_iter()
        .map(|(name, setting, description)| {
            Tuple::new(vec![
                Value::String(name),
                Value::String(setting),
                Value::String(description),
            ])
        })
        .collect();
        (Self::show_all_schema(), rows)
    }

    /// The `SHOW ALL` row shape.
    pub(super) fn show_all_schema() -> Schema {
        Schema::new(vec![
            crate::Column::new("name", crate::DataType::Text),
            crate::Column::new("setting", crate::DataType::Text),
            crate::Column::new("description", crate::DataType::Text),
        ])
    }

    /// True for `SHOW ALL`.
    pub(super) fn is_show_all(sql: &str) -> bool {
        let trimmed = sql.trim();
        starts_with_icase(trimmed, "SHOW ")
            && trimmed
                .get(5..)
                .is_some_and(|rest| rest.trim().trim_end_matches(';').trim().eq_ignore_ascii_case("all"))
    }

    /// This connection's SQL identity for the reporting surfaces (HDB-009): the
    /// authenticated login name published onto the session at the end of
    /// startup, or the documented service user when the session carries none —
    /// an embedder-constructed handler, or the in-crate test harness, neither of
    /// which authenticates anybody.
    fn session_login_identity(&self) -> String {
        self.database
            .session_login_user(self.session_id)
            .ok()
            .flatten()
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| "heliosdb".to_string())
    }

    /// GH#28: `SET` / `RESET` of a connection-lifetime GUC on the simple-query
    /// path (the extended path delegates here). `Ok(Some(()))` when the
    /// statement was one of ours and fully answered (CommandComplete or
    /// ErrorResponse + ReadyForQuery already sent); `Ok(None)` otherwise.
    async fn handle_timeout_guc_statement(&mut self, trimmed: &str, tag: &str) -> Result<Option<()>> {
        if !EmbeddedDatabase::is_timeout_guc_statement(trimmed) {
            return Ok(None);
        }
        match self.database.try_handle_session_timeout_guc(self.session_id, trimmed) {
            Ok(Some(_)) => {
                self.idle_guc_overridden = true;
                self.send_command_complete(tag).await?;
                self.send_ready_for_query().await?;
                Ok(Some(()))
            }
            Ok(None) => Ok(None),
            Err(e) => {
                let code = sqlstate_for_error(&e);
                let hint = if code == crate::network::protocol::sqlstate::CANT_CHANGE_RUNTIME_PARAM {
                    Some(
                        "authentication_timeout is server-scoped: set it with --authentication-timeout or \
                         [server] authentication_timeout in config.toml."
                            .to_string(),
                    )
                } else if code == crate::network::protocol::sqlstate::FEATURE_NOT_SUPPORTED {
                    // c2: `SET LOCAL` of a session-scoped timeout GUC.
                    Some(
                        "Use SET <name> (session scope, until RESET or disconnect) or RESET <name>; \
                         HeliosDB does not scope these parameters to a transaction block."
                            .to_string(),
                    )
                } else {
                    Some(GUC_DURATION_UNITS_HINT.to_string())
                };
                // ErrorResponse + ReadyForQuery, and NO "SET" tag.
                self.send_error("ERROR", code, &e.to_string(), None, hint).await?;
                Ok(Some(()))
            }
        }
    }

    /// HC4: classify `SET [SESSION|LOCAL] ROLE …` and
    /// `SET SESSION AUTHORIZATION …`, which the generic `SET` handler below
    /// used to swallow and acknowledge with zero effect.
    ///
    /// Returns `None` for anything else — including a GUC whose name merely
    /// starts with `role` (`SET role_cache = on`), which the word-boundary
    /// check rejects.
    ///
    /// `pub(super)` so `handler_extended` can ask the SAME question and delegate
    /// to `handle_single_query`: the guard, the wording and the
    /// `[authentication] legacy_acl_noop` escape must not be duplicated for the
    /// extended protocol.
    pub(super) fn parse_set_role_target(trimmed: &str) -> Option<SetRoleTarget> {
        let rest = trimmed.trim_end_matches(';').trim();
        if !starts_with_icase(rest, "SET ") {
            return None;
        }
        // The parameter spellings too (`SET role = x`, `SET session_authorization TO x`).
        if crate::privileges::statement::is_access_statement(rest) {
            return Some(SetRoleTarget);
        }
        // "SET ".len() == 4 (ASCII).
        let mut tail = rest.get(4..)?.trim_start();
        if starts_with_icase(tail, "SESSION ") {
            // "SESSION ".len() == 8.
            let after = tail.get(8..)?.trim_start();
            if starts_with_icase(after, "AUTHORIZATION") {
                let target = after.get("AUTHORIZATION".len()..)?;
                if !target.is_empty() && !target.starts_with([' ', '\t', '\n', '\r', '=']) {
                    return None;
                }
                return Some(SetRoleTarget);
            }
            tail = after;
        } else if starts_with_icase(tail, "LOCAL ") {
            // "LOCAL ".len() == 6.
            tail = tail.get(6..)?.trim_start();
        }
        if starts_with_icase(tail, "ROLE") {
            let target = tail.get(4..)?;
            // Word boundary: `SET role_cache = on` must NOT match.
            if !target.is_empty() && !target.starts_with([' ', '\t', '\n', '\r', '=']) {
                return None;
            }
            return Some(SetRoleTarget);
        }
        None
    }

    /// v01.4: classify `DEALLOCATE [PREPARE] { name | ALL }`. `None` when the
    /// text is not that statement (it then goes to the engine as before).
    pub(crate) fn parse_deallocate_target(trimmed: &str) -> Option<DeallocateTarget> {
        let rest = trimmed.trim_end_matches(';').trim();
        if !starts_with_icase(rest, "DEALLOCATE") {
            return None;
        }
        let mut arg = rest.get("DEALLOCATE".len()..)?;
        if !arg.starts_with(|c: char| c.is_ascii_whitespace()) {
            return None;
        }
        arg = arg.trim_start();
        if starts_with_icase(arg, "PREPARE")
            && arg
                .get(7..)
                .is_some_and(|t| t.starts_with(|c: char| c.is_ascii_whitespace()))
        {
            arg = arg.get(7..)?.trim_start();
        }
        let arg = arg.trim_end();
        if arg.is_empty() {
            return None;
        }
        if arg.eq_ignore_ascii_case("ALL") {
            return Some(DeallocateTarget::All);
        }
        if let Some(inner) = arg.strip_prefix('"') {
            let inner = inner.strip_suffix('"')?;
            if inner.is_empty() {
                return None;
            }
            return Some(DeallocateTarget::Quoted(inner.replace("\"\"", "\"")));
        }
        if arg.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$') {
            return Some(DeallocateTarget::Bare(arg.to_string()));
        }
        None
    }

    /// v01.4: drop the target from this connection's protocol-level statements
    /// AND from the engine's SQL `PREPARE` registry. Returns the command tag.
    /// A name neither holds is SQLSTATE 26000.
    fn deallocate(&mut self, target: DeallocateTarget) -> Result<&'static str> {
        let is_bare = matches!(target, DeallocateTarget::Bare(_));
        match target {
            DeallocateTarget::All => {
                self.prepared_statements.clear_named_statements()?;
                self.database.deallocate_sql_for_session(self.session_id, None)?;
                Ok("DEALLOCATE ALL")
            }
            DeallocateTarget::Bare(name) | DeallocateTarget::Quoted(name) => {
                // The exact spelling first, so `S_1` and `_pg3_0` match the
                // Parse name; then, for a bare name, PostgreSQL's folded form.
                let mut spellings = vec![name.clone()];
                if is_bare {
                    let folded = name.to_lowercase();
                    if folded != name {
                        spellings.push(folded);
                    }
                }
                let mut removed = false;
                for spelling in &spellings {
                    if self.prepared_statements.remove_statement(spelling)? {
                        removed = true;
                        break;
                    }
                }
                let mut engine_removed = false;
                for spelling in &spellings {
                    // The engine keys SQL `PREPARE` names by their spelling in
                    // the statement (quotes included), so ask it the same way.
                    let key_name;
                    let target_name = if is_bare {
                        spelling.as_str()
                    } else {
                        key_name = format!("\"{}\"", spelling.replace('"', "\"\""));
                        key_name.as_str()
                    };
                    match self
                        .database
                        .deallocate_sql_for_session(self.session_id, Some(target_name))
                    {
                        Ok(()) => {
                            engine_removed = true;
                            break;
                        }
                        Err(e) if crate::Error::is_prepared_statement_missing_message(&e.to_string()) => {}
                        Err(e) => return Err(e),
                    }
                }
                if removed || engine_removed {
                    Ok("DEALLOCATE")
                } else {
                    Err(crate::Error::prepared_statement_missing(&name))
                }
            }
        }
    }

    /// Item 5: classify a `DISCARD …` statement, returning the canonical
    /// target (`"ALL" | "PLANS" | "SEQUENCES" | "TEMP"`) or `None` when this is
    /// not a recognized DISCARD form (so it falls through to normal parsing).
    fn parse_discard_target(trimmed: &str) -> Option<&'static str> {
        let rest = trimmed.trim_end_matches(';').trim();
        if !starts_with_icase(rest, "DISCARD ") {
            return None;
        }
        let arg = rest[8..].trim(); // "DISCARD ".len() == 8 (ASCII)
        if arg.eq_ignore_ascii_case("ALL") {
            Some("ALL")
        } else if arg.eq_ignore_ascii_case("PLANS") {
            Some("PLANS")
        } else if arg.eq_ignore_ascii_case("SEQUENCES") {
            Some("SEQUENCES")
        } else if arg.eq_ignore_ascii_case("TEMP") || arg.eq_ignore_ascii_case("TEMPORARY") {
            Some("TEMP")
        } else {
            None
        }
    }
}

/// Convert Schema to FieldDescriptions (text format everywhere).
///
/// Thin wrapper over `codec::wire_plan` + `codec::field_descriptions`: the
/// descriptor is derived from the same plan the DataRow encoders read.
pub(super) fn schema_to_field_descriptions(schema: &Schema) -> Vec<FieldDescription> {
    super::codec::field_descriptions(schema, &super::codec::wire_plan(schema, &[]))
}

/// Convert Schema to FieldDescriptions under the portal's result formats.
/// Binary is advertised only where `codec::wire_plan` grants it, which is
/// exactly where the DataRow encoder will produce it.
pub(super) fn schema_to_field_descriptions_with_formats(
    schema: &Schema,
    result_formats: &[i16],
) -> Vec<FieldDescription> {
    super::codec::field_descriptions(schema, &super::codec::wire_plan(schema, result_formats))
}

/// The text suffix a `Value::Timestamp` carries in column `index`: the UTC
/// offset when the column is declared `timestamptz`, nothing otherwise.
fn timestamptz_suffix(plan: &[super::codec::ColumnCodec], index: usize) -> &'static str {
    match plan.get(index).map(|c| c.text) {
        Some(super::codec::TextForm::TimestamptzUtc) => super::codec::TIMESTAMPTZ_UTC_SUFFIX,
        _ => "",
    }
}

/// HDB-002: is the column at `index` DECLARED `tsvector` / `tsquery`?
///
/// Nano stores both as a `Value::Json` token array, but PostgreSQL prints a
/// tsvector as `'hello' 'world'` — so a client that reads the column back
/// (or a `pg_dump`-shaped round-trip) must see the lexeme form, not `["hello",
/// "world"]`. The declared type is the only thing that distinguishes the two,
/// and the wire plan carries it, exactly as `timestamptz_suffix` above reads
/// it for the UTC offset. A `Value::Json` in a column declared `json`/`jsonb`
/// is untouched.
pub(super) fn is_declared_ts_column(data_type: Option<&crate::DataType>) -> bool {
    matches!(data_type, Some(crate::DataType::TsVector | crate::DataType::TsQuery))
}

/// Convert DataType to PostgreSQL OID
pub(super) fn datatype_to_oid(dt: &crate::DataType) -> i32 {
    match dt {
        crate::DataType::Boolean => 16,
        crate::DataType::Int2 => 21,
        crate::DataType::Int4 => 23,
        crate::DataType::Int8 => 20,
        crate::DataType::Float4 => 700,
        crate::DataType::Float8 => 701,
        // Arbitrary-precision numeric. Must advertise the real `numeric` OID
        // (1700), not 705/unknown — otherwise clients (psycopg, JDBC, …)
        // receive numeric columns as untyped strings and skip decimal parsing,
        // breaking value fidelity for migration/validation tools.
        crate::DataType::Numeric => 1700,
        crate::DataType::Text => 25,
        crate::DataType::Varchar(_) => 1043,
        crate::DataType::Char(_) => 1042, // bpchar
        crate::DataType::Bytea => 17,
        crate::DataType::Json => 114,
        crate::DataType::Jsonb => 3802,
        crate::DataType::Timestamp => 1114,
        crate::DataType::Timestamptz => 1184,
        crate::DataType::Interval => 1186,
        crate::DataType::Date => 1082,
        crate::DataType::Time => 1083,
        crate::DataType::Uuid => 2950,
        // HDB-002: the FTS types carry PostgreSQL's real OIDs.
        crate::DataType::TsVector => 3614,
        crate::DataType::TsQuery => 3615,
        crate::DataType::Jsonpath => 4072,
        crate::DataType::Int4Range => 3904,
        crate::DataType::NumRange => 3906,
        crate::DataType::TsRange => 3908,
        crate::DataType::TstzRange => 3910,
        crate::DataType::DateRange => 3912,
        crate::DataType::Int8Range => 3926,
        crate::DataType::Int4Multirange => 4451,
        crate::DataType::NumMultirange => 4532,
        crate::DataType::TsMultirange => 4533,
        crate::DataType::TstzMultirange => 4534,
        crate::DataType::DateMultirange => 4535,
        crate::DataType::Int8Multirange => 4536,
        crate::DataType::Inet => 869,
        crate::DataType::Cidr => 650,
        crate::DataType::Macaddr => 829,
        crate::DataType::Macaddr8 => 774,
        crate::DataType::Point => 600,
        crate::DataType::Lseg => 601,
        crate::DataType::GeoPath => 602,
        crate::DataType::Box2D => 603,
        crate::DataType::Polygon => 604,
        crate::DataType::Line => 628,
        crate::DataType::Circle => 718,
        crate::DataType::Oid => 26,
        crate::DataType::RegClass => 2205,
        crate::DataType::RegType => 2206,
        crate::DataType::RegProc => 24,
        crate::DataType::Money => 790,
        crate::DataType::PgLsn => 3220,
        // HDB-002 / sprinter 671743292162: `vector` is advertised as TEXT (25)
        // — which is what the value on the wire literally is: pgvector's text
        // form, `[0.1,0.2]`. It deliberately does NOT advertise the user-band
        // OID `pg_type` registers it under (16385). It used to be `1000` here,
        // PostgreSQL's `_bool`.
        //
        // The ORIGINAL reason was the OID-0 ParameterDescription recursion, and
        // that reason is GONE (sprinter 6ac716be10ea): `param_infer` now types
        // every inferred parameter as something `Type::from_oid` resolves, so
        // tokio-postgres' TYPEINFO lookup terminates. Raising this to 16385 is
        // still NOT safe, for a second, independent reason found while closing
        // that item — terminating is not the same as SUCCEEDING:
        //
        //   tokio-postgres reads its TYPEINFO row as `typtype: i8`,
        //   `typelem/typbasetype/typrelid: Oid`, `rngsubtype: Option<Oid>`, and
        //   `i8`/`u32` accept EXACTLY `Type::CHAR` (18) / `Type::OID` (26).
        //   Nano's `pg_type` / `pg_range` views declare those columns `Text` and
        //   `Int4` (`sql::phase3::system_views`), because `crate::DataType` has
        //   no `char`/`oid` variant — so the lookup a 16385 RowDescription
        //   FORCES fails `WrongType` and takes the user's query down with it.
        //   Today's `text` needs no lookup at all, so it works.
        //
        // Shipping 16385 therefore requires typing those catalogue columns as
        // PostgreSQL types first — a `DataType` change, not a wire change. The
        // registry meanwhile keeps 16385 reachable by NAME through `pg_type`
        // (the row and `get_type_oid`), which is how a pgvector client resolves
        // an extension type anyway.
        crate::DataType::Vector(_) => 25,
        // PostgreSQL has one array type per element type, whatever the number of dimensions.
        crate::DataType::Array(inner) if matches!(inner.as_ref(), crate::DataType::Array(_)) => datatype_to_oid(inner),
        crate::DataType::Array(inner) => super::param_infer::array_oid_of(datatype_to_oid(inner)).unwrap_or(705),
    }
}

/// Convert DataType to PostgreSQL size
pub(super) fn datatype_to_size(dt: &crate::DataType) -> i16 {
    match dt {
        crate::DataType::Boolean => 1,
        crate::DataType::Int2 => 2,
        crate::DataType::Int4 => 4,
        crate::DataType::Int8 => 8,
        crate::DataType::Float4 => 4,
        crate::DataType::Float8 => 8,
        crate::DataType::Text => -1, // variable
        crate::DataType::Varchar(_) => -1,
        crate::DataType::Uuid => 16,
        _ => -1,
    }
}

/// Convert Tuple to PostgreSQL wire format values.
/// Uses itoa/ryu for fast numeric formatting (avoids String allocation per value).
pub(super) fn tuple_to_pg_values(tuple: &Tuple) -> Vec<Option<Vec<u8>>> {
    tuple
        .values
        .iter()
        .map(|val| {
            match val {
                Value::Null => None,
                Value::Boolean(b) => Some(if *b { b"t" } else { b"f" }.to_vec()),
                Value::Int2(i) => Some(itoa::Buffer::new().format(*i).as_bytes().to_vec()),
                Value::Int4(i) => Some(itoa::Buffer::new().format(*i).as_bytes().to_vec()),
                Value::Int8(i) => Some(itoa::Buffer::new().format(*i).as_bytes().to_vec()),
                Value::Float4(f) => Some(ryu::Buffer::new().format(*f).as_bytes().to_vec()),
                Value::Float8(f) => Some(ryu::Buffer::new().format(*f).as_bytes().to_vec()),
                Value::String(s) => Some(s.as_bytes().to_vec()),
                // bytea text format is `\x<hex>` (PostgreSQL bytea_output=hex).
                // Emitting the raw bytes makes libpq/psycopg2 apply
                // escape-format un-escaping on the field, which silently drops
                // any 0x5C (backslash) byte — corrupting BLOB/RAW round-trips.
                Value::Bytes(b) => {
                    let mut out = Vec::with_capacity(2 + b.len() * 2);
                    out.extend_from_slice(b"\\x");
                    out.extend_from_slice(hex::encode(b).as_bytes());
                    Some(out)
                }
                Value::Json(j) => Some(j.to_string().into_bytes()),
                Value::Numeric(n) => Some(n.as_bytes().to_vec()),
                Value::Uuid(u) => Some(u.to_string().into_bytes()),
                // PostgreSQL timestamp wire format: microsecond precision,
                // space separator, no trailing timezone on `timestamp without
                // time zone` columns. psycopg's native parser rejects
                // `rfc3339` nanosecond output ("timestamp too large (after
                // year 10K)") — PG itself truncates to 6 fractional digits.
                Value::Timestamp(ts) => Some(ts.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f").to_string().into_bytes()),
                Value::Date(d) => Some(d.format("%Y-%m-%d").to_string().into_bytes()),
                // Same story for TIME — truncate to microseconds.
                Value::Time(t) => Some(t.format("%H:%M:%S%.6f").to_string().into_bytes()),
                Value::Interval(micros) => {
                    let total_secs = micros / 1_000_000;
                    let days = total_secs / 86400;
                    let hours = (total_secs % 86400) / 3600;
                    let mins = (total_secs % 3600) / 60;
                    let secs = total_secs % 60;
                    let s = if days > 0 {
                        format!("{} days {:02}:{:02}:{:02}", days, hours, mins, secs)
                    } else {
                        format!("{:02}:{:02}:{:02}", hours, mins, secs)
                    };
                    Some(s.into_bytes())
                }
                Value::Array(arr) => Some(super::wire_types::array_text(arr).into_bytes()),
                Value::Vector(v) => {
                    // pgvector text format: [1.0,2.0,3.0] (see the fast encoder).
                    let mut buf = String::with_capacity(v.len() * 8 + 2);
                    buf.push('[');
                    let mut ryu_buf = ryu::Buffer::new();
                    for (i, x) in v.iter().enumerate() {
                        if i > 0 {
                            buf.push(',');
                        }
                        buf.push_str(ryu_buf.format(*x));
                    }
                    buf.push(']');
                    Some(buf.into_bytes())
                }
                Value::DictRef { dict_id } => Some(itoa::Buffer::new().format(*dict_id).as_bytes().to_vec()),
                Value::CasRef { hash } => Some(hex::encode(hash).into_bytes()),
                Value::ColumnarRef => Some(b"<columnar>".to_vec()),
                Value::PgScalar(s) => Some(s.0.to_pg_text().into_bytes()),
            }
        })
        .collect()
}

/// Convert Tuple to PostgreSQL wire-format values under the portal's wire
/// plan. The plan's `format` — not the raw Bind request — decides binary vs
/// text per column, so the cell agrees with the RowDescription. A binary
/// column is encoded BY ITS DECLARED TYPE (`codec::encode_binary`): the
/// value is widened to the advertised width, and a value the declared type
/// cannot represent is an error (22P03 on the wire) — never bytes of another
/// width, never a one-cell downgrade to text.
pub(super) fn estimate_raw_tuple_bytes(tuple: &Tuple) -> usize {
    tuple.values.iter().fold(6usize, |acc, v| match v {
        Value::String(s) => acc.saturating_add(4).saturating_add(s.len()),
        Value::Bytes(b) => acc.saturating_add(4).saturating_add(b.len()),
        Value::Numeric(n) => acc.saturating_add(4).saturating_add(n.len()),
        _ => acc.saturating_add(16),
    })
}

pub(super) fn tuple_to_pg_values_with_formats(
    tuple: &Tuple,
    plan: &[super::codec::ColumnCodec],
) -> Result<Vec<Option<Vec<u8>>>> {
    tuple_to_pg_values_with_formats_and_settings(tuple, plan, None)
}

pub(super) fn tuple_to_pg_values_with_formats_and_settings(
    tuple: &Tuple,
    plan: &[super::codec::ColumnCodec],
    settings: Option<&crate::session::scoped::WireFormatSettings>,
) -> Result<Vec<Option<Vec<u8>>>> {
    // Spec R5.2: a row of another width than its RowDescription is an error to
    // the client, never a malformed message.
    if tuple.values.len() != plan.len() {
        return Err(crate::storage::row_shape::refuse_mismatched_row(
            tuple.values.len(),
            plan.len(),
        ));
    }
    tuple
        .values
        .iter()
        .enumerate()
        .map(|(index, val)| {
            let codec = plan.get(index);
            match (val, codec) {
                (Value::Null, _) => Ok(None),
                (_, Some(c)) if c.format == 1 => super::codec::encode_binary(val, c).map(Some),
                _ => match settings {
                    Some(wf) => Ok(super::wire_format::format_value_text_with_settings(val, codec, wf)),
                    None => Ok(single_value_to_pg_text(val, codec)),
                },
            }
        })
        .collect()
}

/// Text form of one value under its column codec: the natural rendering
/// (`tuple_to_pg_values`), plus the UTC offset for a `timestamptz` column.
pub(super) fn single_value_to_pg_text(value: &Value, codec: Option<&super::codec::ColumnCodec>) -> Option<Vec<u8>> {
    if let (Value::Timestamp(ts), Some(super::codec::TextForm::TimestamptzUtc)) = (value, codec.map(|c| c.text)) {
        let mut s = ts.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f").to_string();
        s.push_str(super::codec::TIMESTAMPTZ_UTC_SUFFIX);
        return Some(s.into_bytes());
    }
    // HDB-002: same rule as the direct encoder — a tsvector/tsquery column
    // prints its token array as `'hello' 'world'`.
    if matches!(value, Value::Json(_)) && is_declared_ts_column(codec.map(|c| &c.data_type)) {
        return Some(crate::sql::evaluator::fts_value_to_pg_text(value).into_bytes());
    }
    let tuple = Tuple::new(vec![value.clone()]);
    tuple_to_pg_values(&tuple).into_iter().next().flatten()
}

/// Rewrite PostgreSQL's `TABLE [ONLY] <relation> [ORDER BY ... | LIMIT ...]`
/// query shorthand into `SELECT * FROM <relation> ...` so Simple and Extended
/// protocol paths plan and describe it identically.
pub(crate) fn pg_rewrite_table_shorthand(sql: &str) -> String {
    let body = pg_skip_leading_comments(sql).trim_start();
    if !starts_with_icase(body, "TABLE") {
        return sql.to_string();
    }
    let Some(after_table) = body.get(5..) else {
        return sql.to_string();
    };
    if !after_table.starts_with(char::is_whitespace) {
        return sql.to_string();
    }
    let mut target = after_table.trim_start();
    if starts_with_icase(target, "ONLY") && target.get(4..).is_some_and(|r| r.starts_with(char::is_whitespace)) {
        target = target.get(4..).unwrap_or("").trim_start();
    }
    if target.is_empty() {
        return sql.to_string();
    }
    format!("SELECT * FROM {target}")
}

/// True if `sql` is an `EXPLAIN` statement (including `EXPLAIN ANALYZE` and
/// `EXPLAIN (...)`) that returns its `"QUERY PLAN"` rows with the PostgreSQL
/// `"EXPLAIN"` command tag.
pub(super) fn is_explain_statement(sql: &str) -> bool {
    let trimmed = pg_skip_leading_comments(sql).trim();
    starts_with_icase(trimmed, "EXPLAIN")
        && trimmed
            .as_bytes()
            .get(7)
            .is_some_and(|c| c.is_ascii_whitespace() || *c == b'(')
}

/// Single unified row-returning statement classifier shared across Simple Query,
/// Extended `Describe`, and Extended `Execute` (`SELECT`, `TABLE`, `VALUES`,
/// parenthesized `(SELECT ...)` / `(VALUES ...)`, `WITH ...`, `EXPLAIN ...`,
/// and `SHOW BRANCHES`).
pub(super) fn is_row_returning_sql(sql: &str) -> bool {
    let trimmed = pg_skip_leading_comments(sql).trim();
    if trimmed.is_empty() {
        return false;
    }
    if starts_with_icase(trimmed, "SELECT") && trimmed.as_bytes().get(6).is_none_or(|b| !pg_is_identifier_byte(*b)) {
        return true;
    }
    if starts_with_icase(trimmed, "TABLE") && trimmed.as_bytes().get(5).is_some_and(|b| b.is_ascii_whitespace()) {
        return true;
    }
    if starts_with_icase(trimmed, "VALUES")
        && trimmed
            .as_bytes()
            .get(6)
            .is_some_and(|b| b.is_ascii_whitespace() || *b == b'(')
    {
        return true;
    }
    if trimmed.starts_with('(') {
        return true;
    }
    if starts_with_cte(trimmed) {
        return true;
    }
    if is_explain_statement(trimmed) {
        return true;
    }
    crate::sql::Parser::is_show_branches(trimmed) || crate::repl::pipe_syntax::looks_like_pipe_query(trimmed)
}

/// Quote-, comment-, and parenthesis-aware check for a top-level `RETURNING`
/// clause on an `INSERT` / `UPDATE` / `DELETE` statement.
pub(super) fn has_top_level_returning_clause(sql: &str) -> bool {
    crate::sql::sql_scan::top_level_returning_start(sql).is_some()
}

/// Split a SQL string on `;` while respecting single-quoted strings,
/// double-quoted identifiers and dollar-quoted strings. Mirrors the
/// MySQL handler's splitter
/// (`protocol::mysql::handler::split_sql_respecting_quotes`) with
/// added support for `$$…$$` / `$tag$…$tag$` blocks, which PG uses
/// for procedure bodies and dollar-quoted literals.
///
/// `pub(crate)` for HDB-005: `EmbeddedDatabase::execute_sql_script`
/// replays a `dump_sql` file through this same splitter, so a dump and
/// a multi-statement simple query can never disagree about where one
/// statement ends.
///
/// Every scan below dispatches on ASCII structure characters only, so a
/// non-ASCII byte is copied through as the WHOLE character it starts:
/// the loop used to do `current.push(b as char)` per byte, which
/// Latin-1-expanded each UTF-8 continuation byte and turned `'café'`
/// into `'cafÃ©'`.
pub(crate) fn pg_split_sql_respecting_quotes(sql: &str) -> Vec<String> {
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut in_single_quote = false;
    let mut in_double_quote = false;
    let mut in_dollar: Option<String> = None; // tag between `$` delimiters
    let bytes = sql.as_bytes();
    let mut i = 0usize;

    // Copy the (possibly multi-byte) character starting at `idx` into `out`
    // and return its byte length. `idx` is always on a char boundary because
    // every caller advances by whole characters.
    fn copy_char(sql: &str, idx: usize, out: &mut String) -> usize {
        match sql.get(idx..).and_then(|rest| rest.chars().next()) {
            Some(ch) => {
                out.push(ch);
                ch.len_utf8()
            }
            None => 1,
        }
    }

    while i < bytes.len() {
        let b = bytes[i];
        // Inside a `$tag$ … $tag$` block, we scan for the closing tag.
        if let Some(tag) = &in_dollar {
            if !b.is_ascii() {
                i += copy_char(sql, i, &mut current);
                continue;
            }
            current.push(b as char);
            if b == b'$' {
                // Try to match `$tag$`
                let close = format!("${tag}$");
                if sql.get(i..i + close.len()) == Some(close.as_str()) {
                    for c in close.chars().skip(1) {
                        current.push(c);
                    }
                    i += close.len();
                    in_dollar = None;
                    continue;
                }
            }
            i += 1;
            continue;
        }
        // Inside a single-quoted string: handle escaped quotes and
        // backslash escapes identically to the MySQL splitter.
        if in_single_quote {
            if !b.is_ascii() {
                i += copy_char(sql, i, &mut current);
                continue;
            }
            current.push(b as char);
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    current.push('\'');
                    i += 2;
                    continue;
                }
                in_single_quote = false;
            } else if b == b'\\' {
                if i + 1 < bytes.len() {
                    i += 1 + copy_char(sql, i + 1, &mut current);
                    continue;
                }
            }
            i += 1;
            continue;
        }
        // Inside a `"…"` identifier: only the closing quote ends it. A `;` or
        // `'` there belongs to the NAME (`"a;b"`, `"it's"`) — splitting on it
        // produced two invalid fragments, which is precisely what a `dump_sql`
        // file of such a table replays (HDB-005 quotes every identifier).
        if in_double_quote {
            if !b.is_ascii() {
                i += copy_char(sql, i, &mut current);
                continue;
            }
            current.push(b as char);
            if b == b'"' {
                in_double_quote = false;
            }
            i += 1;
            continue;
        }
        // A COMMENT. Copied through verbatim, but scanned as comment text: it
        // never opens a quote or identifier state and a `;` inside it never
        // ends a statement.
        //
        // Without this the splitter read `--` and `/* … */` as ordinary SQL, so
        // ONE unpaired `"` or `'` anywhere in a comment swallowed every
        // following statement — `-- widen to 24" panel` turned a three-statement
        // migration into one. This splitter also serves the PostgreSQL
        // SIMPLE-QUERY protocol, and Flyway / dbmate / sqlx send whole migration
        // files as one simple query, so that was reachable from the wire
        // (HDB-005 FIX 6).
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            current.push_str("--");
            i += 2;
            // The newline itself is left to the main loop, which copies it
            // like any other whitespace.
            while bytes.get(i).is_some_and(|c| *c != b'\n') {
                i += copy_char(sql, i, &mut current);
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            current.push_str("/*");
            i += 2;
            // Nested, matching `pg_skip_leading_comments` and PostgreSQL:
            // `/* a /* b */ ; */` is one comment. An unterminated comment
            // consumes the rest of the input, which is what PostgreSQL does
            // with it too.
            let mut depth = 1usize;
            loop {
                let Some(&c) = bytes.get(i) else { break };
                if c == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    current.push_str("/*");
                    i += 2;
                    depth += 1;
                    continue;
                }
                if c == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    current.push_str("*/");
                    i += 2;
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                    continue;
                }
                i += copy_char(sql, i, &mut current);
            }
            continue;
        }
        // Start of a dollar-quoted string? `$tag$` where tag is empty or [A-Za-z0-9_]+.
        if b == b'$' {
            let rest = &sql[i + 1..];
            if let Some(end) = rest.find('$') {
                let tag = &rest[..end];
                if tag.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                    current.push('$');
                    for c in tag.chars() {
                        current.push(c);
                    }
                    current.push('$');
                    i += 1 + end + 1;
                    in_dollar = Some(tag.to_string());
                    continue;
                }
            }
        }
        match b {
            b'\'' => {
                in_single_quote = true;
                current.push('\'');
            }
            b'"' => {
                in_double_quote = true;
                current.push('"');
            }
            b';' => {
                let trimmed = current.trim().to_string();
                if !trimmed.is_empty() && !pg_stmt_is_only_comment(&trimmed) {
                    statements.push(trimmed);
                }
                current.clear();
            }
            _ => {
                i += copy_char(sql, i, &mut current);
                continue;
            }
        }
        i += 1;
    }
    let trimmed = current.trim().to_string();
    if !trimmed.is_empty() && !pg_stmt_is_only_comment(&trimmed) {
        statements.push(trimmed);
    }
    // A CREATE TRIGGER with an inline body (`BEGIN …; …; END`) is one statement.
    crate::sql::trigger_syntax::rejoin_inline_triggers(statements)
}

/// KanttBan #23 phase 2.7: return true if `stmt` (already trimmed)
/// contains nothing but SQL line comments (`-- …`) and whitespace.
/// drizzle-kit's getColumnsInfoQuery ends with
/// `ORDER BY a.attnum;  -- Order by column number` — splitting on
/// `;` left the trailing `-- …` as a "statement" which sqlparser
/// rejected with "No SQL statement found". Skipping comment-only
/// segments at the splitter level mirrors PG's tolerance for
/// trailing comments after a terminating semicolon.
fn pg_stmt_is_only_comment(stmt: &str) -> bool {
    // `--` lines AND `/* … */` blocks (the splitter recognises both, so a
    // trailing `/* done */` fragment must not reach the parser as a statement).
    pg_skip_leading_comments(stmt).trim().is_empty()
}

/// Skip the leading `-- …` / `/* … */` comments of a statement so the first
/// real keyword can be read.
///
/// Block comments nest, as in PostgreSQL: `/* a /* b */ c */` is one comment.
/// An unterminated comment leaves nothing (""), so a comment-only or
/// unterminated statement reads as empty. This is the PG wire's own rule; the
/// shared parser (also used by the MySQL wire and the SQLite dialect, which do
/// not nest) is left alone.
pub(crate) fn pg_skip_leading_comments(stmt: &str) -> &str {
    let mut rest = stmt.trim_start();
    loop {
        if let Some(after) = rest.strip_prefix("--") {
            rest = match after.find('\n') {
                Some(newline) => after.get(newline + 1..).unwrap_or(""),
                // A `-- …` comment with no newline is the whole statement.
                None => "",
            };
        } else if rest.starts_with("/*") {
            // Unterminated: nothing after it can be a keyword.
            rest = rest.get(pg_block_comment_len(rest)..).unwrap_or("");
        } else {
            return rest;
        }
        rest = rest.trim_start();
    }
}

/// Byte length of the (possibly nested) block comment that `s` starts with
/// (`s` must start with `/*`). An unterminated comment runs to the end.
fn pg_block_comment_len(s: &str) -> usize {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let pair = (bytes.get(i).copied(), bytes.get(i + 1).copied());
        if pair == (Some(b'/'), Some(b'*')) {
            depth += 1;
            i += 2;
        } else if pair == (Some(b'*'), Some(b'/')) {
            depth = depth.saturating_sub(1);
            i += 2;
            if depth == 0 {
                return i;
            }
        } else {
            i += 1;
        }
    }
    bytes.len()
}

#[inline]
fn pg_is_identifier_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

fn pg_is_call_statement(sql: &str) -> bool {
    let statement = pg_skip_leading_comments(sql);
    starts_with_icase(statement, "CALL")
        && statement
            .as_bytes()
            .get(4)
            .is_some_and(|byte| byte.is_ascii() && !pg_is_identifier_byte(*byte))
}

/// Case-insensitive whole-word search. `upper` must already be
/// `to_ascii_uppercase`d; `word` must be an uppercase ASCII keyword.
///
/// Word boundaries are what make this usable on raw SQL text: `INSERTED_AT`
/// must not read as `INSERT`, and `INTO` must not match inside `INTOLERANT`.
fn pg_contains_keyword(upper: &str, word: &str) -> bool {
    let bytes = upper.as_bytes();
    let mut from = 0usize;
    while let Some(rest) = upper.get(from..) {
        let Some(offset) = rest.find(word) else {
            return false;
        };
        let at = from + offset;
        let before_ok = at == 0 || bytes.get(at - 1).map_or(true, |b| !pg_is_identifier_byte(*b));
        let after_ok = bytes.get(at + word.len()).map_or(true, |b| !pg_is_identifier_byte(*b));
        if before_ok && after_ok {
            return true;
        }
        // `word` is ASCII and matched at a char boundary, so skipping the whole
        // match keeps `from` on a boundary.
        from = at + word.len();
    }
    false
}

/// HDB-004 (fix pass): can this statement write table data?
///
/// The implicit transaction block a multi-statement simple query opens is not
/// free — it clears the result cache, it raises the process-wide
/// `session_txn_count` that gates OTHER sessions' autocommit fast paths, and,
/// under `storage.serializable_policy = "error"`, it can FAIL outright for a
/// session that asked for SERIALIZABLE. Opening it in front of `SELECT 1` buys
/// nothing: a statement that cannot write has nothing to roll back, and the
/// batch's atomicity is decided entirely by the statements that can.
///
/// So the block is opened lazily, in front of the first statement that might
/// write; once open it stays open for the rest of the message.
///
/// The classifier is deliberately asymmetric: FALSE is only returned for shapes
/// that are known not to write table data, and anything unrecognised answers
/// TRUE (open the block). A false TRUE costs a transaction that had nothing to
/// do; a false FALSE would silently leave a write outside the block — the bug
/// this whole item is about.
///
/// Transactional DDL (`CREATE` / `ALTER` / `DROP` / `COMMENT` / `GRANT` / `REVOKE`)
/// answers TRUE (`test_ddl_in_transaction_rollback_is_undone`), opening the implicit
/// block so multi-statement batches stage and roll back atomically.
/// GH#40: is `word` the statement's first keyword (followed by whitespace,
/// `;` or the end)?
fn pg_first_word_is(stmt: &str, word: &str) -> bool {
    starts_with_icase(stmt, word)
        && stmt
            .get(word.len()..)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(|c: char| c.is_whitespace() || c == ';'))
}

fn statement_can_write_data(stmt: &str) -> bool {
    let trimmed = pg_skip_leading_comments(stmt).trim();
    if trimmed.is_empty() {
        return false;
    }
    // BEGIN / COMMIT / ROLLBACK / ROLLBACK TO SAVEPOINT — the boundaries
    // themselves never write rows. (`open_implicit_block_if_needed` keeps its
    // own explicit BEGIN check: that one is about ownership, not writes.)
    if classify_transaction_control(trimmed).is_some() {
        return false;
    }
    let keyword = trimmed
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .find(|word| !word.is_empty())
        .unwrap_or("")
        .to_ascii_uppercase();
    let upper = trimmed.to_ascii_uppercase();
    match keyword.as_str() {
        // `SELECT … INTO new_table` writes; every other SELECT reads.
        // `SELECT … INTO t` writes; `pg_advisory_xact_lock(k)` must live until
        // the end of the message (transaction scope), so it opens the block too.
        // GH#40: so does `pg_notify(…)`, whose notification must wait for the
        // batch to commit (and be folded with the batch's other ones).
        "SELECT" => {
            pg_contains_keyword(&upper, "INTO") || upper.contains("ADVISORY_XACT_LOCK") || upper.contains("PG_NOTIFY")
        }
        // GH#40: a NOTIFY is delivered when its transaction commits — the
        // batch's implicit block, so a later failing statement drops it.
        "NOTIFY" => true,
        // A CTE is a write if its body is (`WITH x AS (…) INSERT …`, or the
        // data-modifying-CTE form `WITH x AS (DELETE … RETURNING *) SELECT …`).
        "WITH" => {
            pg_contains_keyword(&upper, "INTO")
                || pg_contains_keyword(&upper, "INSERT")
                || pg_contains_keyword(&upper, "UPDATE")
                || pg_contains_keyword(&upper, "DELETE")
                || pg_contains_keyword(&upper, "MERGE")
        }
        // Plain `EXPLAIN` only plans — but `EXPLAIN ANALYZE` RUNS the inner
        // statement in this engine (`sql::executor::explain::execute_for_analyze`),
        // so `EXPLAIN ANALYZE INSERT …` is a write and must not be left outside
        // the block. Any EXPLAIN ANALYZE opens it; the read-only ones pay a
        // transaction with nothing to do, which is the safe direction.
        "EXPLAIN" => pg_contains_keyword(&upper, "ANALYZE"),
        // Transactional DDL opens the multi-statement implicit block just like
        // PostgreSQL so a multi-statement `CREATE TABLE ...; INSERT ...; <err>`
        // rolls back the schema change too. Statements refused in a transaction
        // block (`CREATE DATABASE`, `ALTER SYSTEM`, `VACUUM`, etc.) return false
        // when leading; if a block is already open, `ddl_txn` refuses them with
        // SQLSTATE 25001.
        "CREATE" | "ALTER" | "DROP" | "COMMENT" | "GRANT" | "REVOKE" => {
            crate::ddl_txn::check_sql_allowed_in_transaction_block(trimmed).is_ok()
        }
        // sprinter 6bc4a4040eb7 (B4 fix pass): binds the session, as `SET
        // heliosdb.branch` does. In a block it would be refused for being in one, and
        // the batch's next statement would never be answered for itself.
        "USE" if crate::sql::Parser::is_use_branch(trimmed) => false,
        // Read-only, session-local, or non-transactional by nature.
        "SHOW" | "SET" | "RESET" | "VALUES" | "TABLE" | "DISCARD" | "VACUUM" | "ANALYZE" | "REINDEX" | "CHECKPOINT"
        | "CLUSTER" | "REFRESH" | "MERGE"
            if pg_contains_keyword(&upper, "BRANCH") =>
        {
            false
        }
        "SHOW" | "SET" | "RESET" | "VALUES" | "TABLE" | "DISCARD" | "VACUUM" | "ANALYZE" | "REINDEX" | "CHECKPOINT"
        | "CLUSTER" | "REFRESH" | "PREPARE" | "DEALLOCATE" | "LISTEN" | "UNLISTEN" | "SAVEPOINT" | "RELEASE" => false,
        // INSERT / UPDATE / DELETE / MERGE / TRUNCATE / COPY / CALL / DO /
        // REFRESH / LOCK / EXECUTE — and anything this classifier has never
        // heard of.
        _ => true,
    }
}

#[cfg(test)]
mod statement_write_classifier_tests {
    //! HDB-004 fix pass. The rule that decides whether a statement is worth an
    //! implicit transaction block. Every FALSE here is a promise that the
    //! statement cannot write table data.
    use super::statement_can_write_data as can_write;

    #[test]
    fn ctas_and_advisory_xact_locks_and_transactional_ddl_open_a_block() {
        for sql in [
            "CREATE TABLE staging AS SELECT * FROM orders",
            "CREATE TABLE t (id INT)",
            "ALTER TABLE t ADD COLUMN b INT",
            "DROP TABLE t",
            "CREATE INDEX i ON t (id)",
            "CREATE VIEW v AS TABLE t",
            "create materialized view mv as select 1",
            "COMMENT ON TABLE items IS 'x'",
            "GRANT SELECT ON items TO alice",
            "REVOKE SELECT ON items FROM alice",
            "SELECT pg_advisory_xact_lock(72707369)",
            "SELECT pg_try_advisory_xact_lock(1)",
            "SELECT * INTO copy_t FROM t",
        ] {
            assert!(can_write(sql), "{sql:?} must open the implicit block");
        }
        for sql in [
            "CREATE DATABASE db2",
            "ALTER SYSTEM SET shared_buffers = '64MB'",
            "REFRESH MATERIALIZED VIEW mv",
            "VACUUM",
            "SELECT pg_advisory_lock(1)",
        ] {
            assert!(!can_write(sql), "{sql:?} must not open the implicit block");
        }
    }

    /// GH#40: a notification is delivered when its transaction commits, so a
    /// batch's `NOTIFY` / `pg_notify` waits for the batch (and a later failing
    /// statement drops it).
    #[test]
    fn notify_and_pg_notify_open_the_implicit_block() {
        for sql in ["NOTIFY chan", "notify chan, 'x'", "SELECT pg_notify('chan', 'x')"] {
            assert!(can_write(sql), "{sql:?} must open the implicit block");
        }
    }

    #[test]
    fn read_only_and_non_transactional_statements_do_not_open_a_block() {
        for sql in [
            "SELECT 1",
            "select count(*) from items",
            "  SELECT * FROM t WHERE name = 'x'  ",
            "WITH c AS (SELECT 1) SELECT * FROM c",
            "SHOW search_path",
            "SET application_name = 'hdb004'",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "RESET ALL",
            "EXPLAIN SELECT 1",
            "EXPLAIN INSERT INTO items VALUES (1)",
            "VALUES (1), (2)",
            "TABLE items",
            "DISCARD ALL",
            "VACUUM",
            "ANALYZE items",
            "REINDEX TABLE items",
            "CHECKPOINT",
            "PREPARE p AS SELECT 1",
            "DEALLOCATE p",
            "LISTEN chan",
            "UNLISTEN chan",
            "REFRESH MATERIALIZED VIEW mv",
            "SAVEPOINT sp1",
            "RELEASE SAVEPOINT sp1",
            "BEGIN",
            "START TRANSACTION",
            "COMMIT",
            "END",
            "ROLLBACK",
            "ABORT",
            "ROLLBACK TO SAVEPOINT sp1",
            "",
            "   ",
            "-- just a comment",
        ] {
            assert!(!can_write(sql), "`{sql}` must NOT open an implicit block");
        }
    }

    /// sprinter 6bc4a4040eb7 (B4 fix pass): `USE BRANCH` binds the session, like `SET`,
    /// so a batch's next statement is answered for itself: on a standby, 25006 for a
    /// write. It used to open the block, and be refused 25001 for being in it.
    #[test]
    fn use_branch_opens_no_block() {
        assert!(!can_write("USE BRANCH dev"));
        assert!(!can_write("use database branch dev"));
        assert!(
            can_write("USE dev"),
            "not a branch statement: anything unknown opens it"
        );
    }

    #[test]
    fn anything_that_can_write_opens_the_block() {
        for sql in [
            "INSERT INTO items VALUES (1)",
            "insert into items values (1)",
            "UPDATE items SET id = 2",
            "DELETE FROM items",
            "MERGE INTO items USING src ON src.id = items.id WHEN MATCHED THEN DELETE",
            "TRUNCATE items",
            "COPY items FROM STDIN",
            "CALL do_work()",
            "DO $$ BEGIN INSERT INTO items VALUES (1); END $$",
            "LOCK TABLE items",
            "EXECUTE p",
            // SELECT INTO and the data-modifying CTE forms.
            "SELECT * INTO backup FROM items",
            "select id into backup from items",
            "WITH c AS (SELECT 1) INSERT INTO items SELECT * FROM c",
            "WITH gone AS (DELETE FROM items RETURNING id) SELECT count(*) FROM gone",
            "WITH c AS (UPDATE items SET id = 1 RETURNING id) SELECT * FROM c",
            // EXPLAIN ANALYZE executes the inner statement here, so it is a
            // write whenever the inner statement is (and harmlessly opens the
            // block when it is not).
            "EXPLAIN ANALYZE INSERT INTO items VALUES (1)",
            "explain analyze select 1",
            // Unknown: the classifier fails OPEN, never silently outside the
            // block.
            "FROBNICATE items",
        ] {
            assert!(can_write(sql), "`{sql}` MUST open an implicit block");
        }
    }

    #[test]
    fn leading_comments_do_not_hide_the_keyword() {
        assert!(can_write("-- pgbouncer prelude\nINSERT INTO items VALUES (1)"));
        assert!(can_write("/* app: web */ UPDATE items SET id = 1"));
        assert!(!can_write("-- pgbouncer prelude\nSELECT 1"));
        assert!(!can_write("/* app: web */ SELECT 1"));
        assert!(!can_write("/* a */ -- b\n   SELECT 1"));
    }

    #[test]
    fn identifiers_that_merely_contain_a_keyword_are_not_writes() {
        // The word-boundary guard: without it every one of these would open a
        // useless block (and `INTO`-in-a-name would misclassify a plain read).
        assert!(!can_write("SELECT inserted_at FROM items"));
        assert!(!can_write("SELECT * FROM update_log"));
        assert!(!can_write("WITH c AS (SELECT deleted_at FROM items) SELECT * FROM c"));
        assert!(!can_write("SELECT intolerant FROM items"));
    }
}

/// Detect `DO $$ … $$` / `DO [LANGUAGE plpgsql] $tag$ … $tag$;` blocks
/// at statement level so we can strip the wrapper and execute the
/// plain-SQL body statement-by-statement.
fn pg_looks_like_do_block(trimmed: &str) -> bool {
    let upper = trimmed.trim_start().to_ascii_uppercase();
    upper.starts_with("DO $") || upper.starts_with("DO LANGUAGE ")
}

/// Rewrite PG's `SELECT FROM …` empty-projection shorthand to `SELECT 1 FROM …`
/// so the SQL parser can read it. drizzle-kit's getColumnsInfoQuery uses the
/// empty form inside `EXISTS (SELECT FROM pg_attrdef ad WHERE …)`. Only code is
/// changed: text in a literal, a quoted name, a function body or a comment that
/// holds these words stays as it is.
pub(crate) fn pg_rewrite_empty_projection(query: &str) -> String {
    crate::sql::sql_scan::fill_empty_projection(query).into_owned()
}

/// Split a DO-block body into its main BEGIN body and the list of
/// exception names declared in the trailing `EXCEPTION` clause.
///
/// drizzle-kit emits this exact shape and nothing else for the
/// EXCEPTION case — we don't try to parse the THEN action since
/// it's always `null` (a no-op).
fn pg_split_exception(body: &str) -> (&str, Vec<String>) {
    let upper = body.to_ascii_uppercase();
    // KanttBan #14 (v3.30.1 smoke): the previous needle `" EXCEPTION "`
    // only matched space-bounded EXCEPTION. drizzle-kit emits a
    // multi-line shape with a newline before `EXCEPTION`, which
    // slipped past the split — `pg_detect_plpgsql` then ran on the
    // un-stripped body and (after we taught it to ignore IF NOT EXISTS)
    // the unstripped EXCEPTION clause leaked through to the SQL
    // splitter, which fed `EXCEPTION WHEN duplicate_object …` to
    // sqlparser as a top-level statement and parse-errored.
    //
    // Find the standalone `EXCEPTION` keyword by checking for any
    // ASCII whitespace immediately before and after it.
    let offset = upper
        .match_indices("EXCEPTION")
        .find(|(idx, _)| {
            let before_ok = *idx == 0
                || upper
                    .as_bytes()
                    .get(*idx - 1)
                    .copied()
                    .is_some_and(|b| b.is_ascii_whitespace());
            let after_pos = *idx + "EXCEPTION".len();
            let after_ok = after_pos == upper.len()
                || upper
                    .as_bytes()
                    .get(after_pos)
                    .copied()
                    .is_some_and(|b| b.is_ascii_whitespace());
            before_ok && after_ok
        })
        .map(|(idx, _)| idx);
    let Some(offset) = offset else {
        return (body, Vec::new());
    };
    let main = &body[..offset];
    let exception_block = &body[offset + "EXCEPTION".len()..];

    // Collect every identifier following a `WHEN` keyword. Multiple
    // exceptions can be OR'd: `WHEN a OR b THEN …`. We don't try to
    // parse `THEN <stmt>` — the action is implied no-op for our use.
    let mut codes = Vec::new();
    let upper_eb = exception_block.to_ascii_uppercase();
    let mut search_from = 0;
    while let Some(rel) = upper_eb[search_from..].find("WHEN") {
        let start = search_from + rel + "WHEN".len();
        // Read identifiers until THEN.
        let after = &upper_eb[start..];
        let then_pos = after.find("THEN").unwrap_or(after.len());
        let conditions = &after[..then_pos];
        for name in conditions.split(|c: char| c == ',' || c == '|' || c == 'O' && false) {
            // Split conservatively on commas, tabs, OR (matched as an identifier).
            for token in name.split_whitespace() {
                let cleaned: String = token
                    .chars()
                    .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect();
                if cleaned.is_empty() || cleaned.eq_ignore_ascii_case("OR") {
                    continue;
                }
                codes.push(cleaned.to_lowercase());
            }
        }
        search_from = start + then_pos.min(after.len());
        if search_from >= upper_eb.len() {
            break;
        }
    }
    (main, codes)
}

/// Return true if `error_message` matches any of the named PG exception
/// conditions in `codes`. Only the codes drizzle-kit actually emits
/// are mapped — others fall through (safer to surface unknown errors
/// than to silently swallow them).
fn pg_exception_matches(codes: &[String], error_message: &str) -> bool {
    if codes.is_empty() {
        return false;
    }
    let lower = error_message.to_ascii_lowercase();
    for code in codes {
        let matches = match code.as_str() {
            // "already exists" family (drizzle's idempotent ADD)
            "duplicate_object" | "duplicate_table" | "duplicate_column" | "duplicate_database" | "duplicate_schema"
            | "duplicate_function" | "duplicate_alias" => lower.contains("already exists"),
            "unique_violation" => lower.contains("unique") || lower.contains("duplicate key"),
            "undefined_table" | "undefined_object" | "undefined_column" | "undefined_function" => {
                lower.contains("does not exist") || lower.contains("not found")
            }
            // OTHERS catches everything — drizzle uses this rarely.
            "others" => true,
            _ => false,
        };
        if matches {
            return true;
        }
    }
    false
}

/// Scan a DO-block body for PL/pgSQL control-flow tokens we can't
/// interpret. Returns `Some(keyword)` when one is found, so the
/// caller can put the offending token into the error message.
///
/// Kept simple on purpose — whole-word, case-insensitive substring
/// check. Will miss the occasional corner case (`IF` inside a string
/// literal), but those are false positives that lead to a clear
/// error rather than silent data issues.
fn pg_detect_plpgsql(body: &str) -> Option<&'static str> {
    let upper = body.to_ascii_uppercase();
    // KanttBan #14 (v3.30.1): strip the SQL DDL idioms `IF NOT EXISTS`
    // / `IF EXISTS` before scanning. drizzle-kit emits
    //   DO $$ BEGIN CREATE TABLE IF NOT EXISTS … END $$;
    // and the literal `IF` inside that DDL would otherwise trip the
    // PL/pgSQL `IF` detector below — even though the body is plain SQL.
    let scrubbed = upper.replace(" IF NOT EXISTS ", " ").replace(" IF EXISTS ", " ");
    // Whole-word matches — bracket each keyword with a non-alnum
    // lookalike by padding the haystack.
    let padded = format!(" {scrubbed} ");
    // Note: `EXCEPTION` intentionally absent — handled via
    // `pg_split_exception` upstream. drizzle-kit emits idempotent
    // ALTERs as `DO $$ BEGIN <stmt>; EXCEPTION WHEN duplicate_object
    // THEN null; END $$;` which we now run.
    const KEYWORDS: &[&str] = &[
        " DECLARE ",
        " IF ",
        " LOOP ",
        " FOR ",
        " WHILE ",
        " RAISE ",
        " RETURN ",
        " PERFORM ",
        " EXIT ",
        " CONTINUE ",
    ];
    for kw in KEYWORDS {
        if padded.contains(kw) {
            // Strip the leading/trailing spaces for the error message.
            let trimmed: &str = kw.trim();
            return Some(match trimmed {
                "DECLARE" => "DECLARE",
                "IF" => "IF",
                "LOOP" => "LOOP",
                "FOR" => "FOR",
                "WHILE" => "WHILE",
                "RAISE" => "RAISE",
                "RETURN" => "RETURN",
                "PERFORM" => "PERFORM",
                "EXIT" => "EXIT",
                "CONTINUE" => "CONTINUE",
                _ => "plpgsql",
            });
        }
    }
    // Also catch the `:=` assignment operator.
    if body.contains(":=") {
        return Some(":=");
    }
    None
}

/// Extract the text between the opening and closing `$tag$` markers
/// of a `DO` block. Returns `None` if the delimiters can't be matched.
fn pg_extract_do_block_body(sql: &str) -> Option<&str> {
    // Skip past `DO` and optional `LANGUAGE plpgsql` preamble.
    let trimmed = sql.trim();
    let after_do = trimmed.get(2..)?.trim_start();
    let after_lang = if after_do.to_ascii_uppercase().starts_with("LANGUAGE") {
        let after = after_do.get("LANGUAGE".len()..)?.trim_start();
        // Eat the language identifier
        let ident_end = after.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))?;
        after.get(ident_end..)?.trim_start()
    } else {
        after_do
    };

    // Expect `$tag$` opener — tag may be empty.
    if !after_lang.starts_with('$') {
        return None;
    }
    let rest = after_lang.get(1..)?;
    let tag_end = rest.find('$')?;
    let tag = rest.get(..tag_end)?;
    let closer = format!("${tag}$");
    let body_start_abs = sql.len() - rest.len() + tag_end + 1;
    let body_search = sql.get(body_start_abs..)?;
    let close_rel = body_search.find(&closer)?;
    sql.get(body_start_abs..body_start_abs + close_rel)
}

/// Strip optional `BEGIN` / `END` tokens that wrap a PL/pgSQL-style
/// DO body. Keeps the inner statements intact so the splitter can
/// run each one independently.
fn pg_strip_begin_end(body: &str) -> &str {
    let mut s = body.trim();
    if s.to_ascii_uppercase().starts_with("BEGIN") {
        s = s.get(5..).map(str::trim_start).unwrap_or(s);
    }
    // Strip a trailing `END;` or `END`.
    let u = s.to_ascii_uppercase();
    for suffix in ["END;", "END"] {
        if u.ends_with(suffix) {
            s = s.get(..s.len() - suffix.len()).map(str::trim_end).unwrap_or(s);
            break;
        }
    }
    s
}

#[cfg(test)]
mod plpgsql_detection_tests {
    use super::pg_detect_plpgsql;

    #[test]
    fn create_table_if_not_exists_is_plain_sql() {
        // KanttBan #14 (v3.30.1): drizzle-kit wraps DDL in
        //   DO $$ BEGIN CREATE TABLE IF NOT EXISTS … END $$;
        // The IF in IF NOT EXISTS must NOT be flagged as PL/pgSQL.
        assert_eq!(pg_detect_plpgsql("CREATE TABLE IF NOT EXISTS foo (id integer);"), None,);
        assert_eq!(pg_detect_plpgsql("DROP TABLE IF EXISTS foo;"), None,);
        assert_eq!(pg_detect_plpgsql("create index if not exists ix_foo on foo(id);"), None,);
    }

    #[test]
    fn real_plpgsql_if_still_detected() {
        // A genuine PL/pgSQL IF block must still be flagged.
        assert_eq!(pg_detect_plpgsql("IF x > 0 THEN PERFORM 1; END IF;"), Some("IF"),);
    }

    #[test]
    fn other_plpgsql_keywords_still_detected() {
        assert_eq!(pg_detect_plpgsql("LOOP exit; END LOOP;"), Some("LOOP"));
        assert_eq!(pg_detect_plpgsql("RAISE NOTICE 'hi';"), Some("RAISE"));
        assert_eq!(pg_detect_plpgsql("DECLARE v integer;"), Some("DECLARE"));
    }
}

#[cfg(test)]
mod datatype_oid_tests {
    use super::datatype_to_oid;
    use crate::DataType;

    /// Numeric/decimal columns MUST advertise the real `numeric` OID (1700),
    /// not 705/unknown. Regression for the Any2HeliosDB Oracle→Nano data-fidelity
    /// gap: with OID 705, psycopg returns numeric columns as untyped strings, so
    /// `NUMBER(10,2)` values like 98000.0 fail checksum comparison against the
    /// source (which normalizes the decimal). See a2h test-data EMPLOYEES.
    #[test]
    fn numeric_advertises_numeric_oid_not_unknown() {
        assert_eq!(datatype_to_oid(&DataType::Numeric), 1700);
        assert_ne!(datatype_to_oid(&DataType::Numeric), 705);
    }

    /// Other scalar types that previously fell through to 705/unknown.
    #[test]
    fn scalar_types_map_to_canonical_oids() {
        assert_eq!(datatype_to_oid(&DataType::Char(10)), 1042); // bpchar
        assert_eq!(datatype_to_oid(&DataType::Timestamptz), 1184);
        assert_eq!(datatype_to_oid(&DataType::Interval), 1186);
        // Spot-check the already-correct ones didn't regress.
        assert_eq!(datatype_to_oid(&DataType::Int4), 23);
        assert_eq!(datatype_to_oid(&DataType::Int8), 20);
        assert_eq!(datatype_to_oid(&DataType::Float8), 701);
        assert_eq!(datatype_to_oid(&DataType::Timestamp), 1114);
    }

    /// HDB-002. `tsvector`/`tsquery` advertise PostgreSQL's real OIDs, which
    /// are BUILTINS in every driver — so a client resolves them locally.
    ///
    /// `vector` must NOT advertise the user-band OID it is registered under in
    /// `pg_type` (16385). tokio-postgres — and with it sqlx and Prisma's query
    /// engine — resolves an unknown result-column OID by preparing its own
    /// TYPEINFO query against the server. `text` is both safe and honest: the
    /// value on the wire IS text (`[0.1,0.2]`), and needs no lookup. The
    /// registry OID stays reachable by name through `pg_type` (`BUILTIN_TYPES`
    /// / `get_type_oid`).
    ///
    /// The recursion that first forced this (`$1` described as OID 0) is fixed
    /// — sprinter 6ac716be10ea — but 16385 is still refused: see
    /// `datatype_to_oid`'s comment for the SECOND blocker, that Nano's
    /// `pg_type` / `pg_range` columns are `Text`/`Int4` where the driver's
    /// TYPEINFO row demands `char`/`oid`, so the lookup 16385 forces fails
    /// `WrongType` instead of recursing. Loud either way, and today's `text`
    /// avoids the lookup entirely.
    #[test]
    fn fts_types_take_builtin_oids_and_vector_stays_text() {
        assert_eq!(datatype_to_oid(&DataType::TsVector), 3614);
        assert_eq!(datatype_to_oid(&DataType::TsQuery), 3615);
        assert_eq!(datatype_to_oid(&DataType::Vector(3)), 25);
        assert_ne!(
            datatype_to_oid(&DataType::Vector(3)),
            16385,
            "a user-band OID in a RowDescription hangs every rust-postgres client"
        );
    }
}

// ============================================================================
// SQLSTATE mapping (D4 phase 1)
// ============================================================================

/// Run a synchronous, per-statement database call under `catch_unwind`.
///
/// A panic in the planner/evaluator — e.g. an integer-overflow panic under
/// `overflow-checks = true`, or an allocation-size panic — would otherwise
/// unwind the connection's Tokio task and drop the client (observed as
/// CONN_LOST in the corpus). This guard converts such a panic into a
/// recoverable `XX000` error that flows through the normal `?` /
/// `send_error_for_query` path, so the connection survives and the
/// transaction is marked failed exactly as for any other statement error.
///
/// Cost: `catch_unwind` installs a landing pad but fires **once per
/// statement**, never per row, on a path already dominated by planning and
/// I/O; in the non-panicking case it is a no-op guard, so throughput is
/// unaffected. `parking_lot` locks (used throughout the engine) do not
/// poison, so a caught panic releases its guards cleanly and cannot wedge or
/// cascade into other connections.
pub(crate) fn run_guarded<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(result) => result,
        Err(_) => Err(Error::query_execution("internal error while executing statement")),
    }
}

/// W3.3: run one autocommit wire statement, retrying a same-row write conflict
/// (`Error::WriteConflict` → SQLSTATE 40001) against a fresh snapshot with a
/// scheduler-yielding backoff.
///
/// `retriable` is the caller's autocommit gate: it must be `false` whenever the
/// session has an open explicit transaction, so a 40001 there surfaces
/// untouched and the client owns the retry (the PostgreSQL contract, design
/// §5.2). Each attempt re-invokes `op`, which rebuilds a fresh implicit
/// transaction with a new snapshot (`next_timestamp`); a rolled-back failed
/// attempt leaves no partial effect, so a retried INSERT may skip durable
/// sequence values but never double-applies rows (design §5.1/§5.5).
///
/// The wait between attempts is `tokio::time::sleep(..).await`, NEVER
/// `std::thread::sleep`: a synchronous sleep on a tokio worker re-pins it and
/// reproduces the worker-starvation livelock the retry exists to break (design
/// §5.4 sub-case 2a). Deadlocks (`Error::deadlock` → 40P01) and every other
/// error are NOT retried — `StatementRetryPolicy::retry_after` keys only on
/// `WriteConflict` — so a true deadlock cannot be spun into a livelock. A free
/// function (not a `&self` method) so the returned future borrows no `&self`
/// across the await and stays `Send` for the spawned connection task; each
/// attempt is panic-guarded exactly as the un-retried call sites were.
pub(crate) async fn run_with_retry<T>(
    policy: crate::storage::StatementRetryPolicy,
    retriable: bool,
    mut op: impl FnMut() -> Result<T>,
) -> Result<T> {
    // Fast path: retry disabled (the default) or inside an explicit txn — one
    // guarded attempt, identical to the pre-W3.3 call sites.
    if !retriable || !policy.is_enabled() {
        return run_guarded(|| op());
    }
    let mut retries_done: u32 = 0;
    loop {
        let outcome = run_guarded(|| op());
        // Extract the backoff (a Copy Duration) and drop `outcome` BEFORE the
        // await so nothing non-trivial is held across the yield point.
        let backoff = match &outcome {
            Err(e) => policy.retry_after(retries_done, e),
            Ok(_) => None,
        };
        match backoff {
            Some(delay) => {
                retries_done += 1;
                drop(outcome);
                tokio::time::sleep(delay).await;
            }
            None => return outcome,
        }
    }
}

/// sprinter 6bc4a4040eb7 (phase B1): the branch a startup packet's `options`
/// parameter selects — `-c heliosdb.branch=<b>`, `-cheliosdb.branch=<b>` or
/// `--heliosdb.branch=<b>` — or `None` when it names none.
///
/// The value is split the way libpq / the postmaster split it
/// (`pg_split_opts`): on unescaped whitespace, with `\` escaping the next
/// character. Only `heliosdb.branch` is read here; every other option is left
/// exactly as unapplied as it was before (this server has never honoured
/// `options`). When the parameter is given more than once the LAST wins, as a
/// repeated `-c` does in PostgreSQL.
pub(crate) fn startup_options_branch(options: &str) -> Option<String> {
    startup_options_param(options, crate::BRANCH_GUC)
}

pub(crate) fn startup_options_param(options: &str, target_name: &str) -> Option<String> {
    let mut tokens: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut chars = options.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(escaped) = chars.next() {
                current.push(escaped);
                in_token = true;
            }
        } else if c.is_whitespace() {
            if in_token {
                tokens.push(std::mem::take(&mut current));
                in_token = false;
            }
        } else {
            current.push(c);
            in_token = true;
        }
    }
    if in_token {
        tokens.push(current);
    }

    let mut found = None;
    let mut iter = tokens.into_iter();
    while let Some(token) = iter.next() {
        let setting = if token == "-c" {
            iter.next()
        } else if let Some(rest) = token.strip_prefix("--") {
            Some(rest.to_string())
        } else {
            token.strip_prefix("-c").map(str::to_string)
        };
        let Some(setting) = setting else {
            continue;
        };
        if let Some((name, value)) = setting.split_once('=') {
            if name.trim().eq_ignore_ascii_case(target_name) {
                found = Some(value.trim().trim_matches('\'').to_string());
            }
        }
    }
    found
}

#[cfg(test)]
mod b1_startup_options_tests {
    use super::startup_options_branch;

    /// sprinter 6bc4a4040eb7 (B1): the three spellings PostgreSQL accepts in
    /// `options`, escapes, other options left alone, and last-wins.
    #[test]
    fn startup_options_branch_reads_every_spelling() {
        assert_eq!(startup_options_branch("-c heliosdb.branch=b").as_deref(), Some("b"));
        assert_eq!(startup_options_branch("-cheliosdb.branch=b").as_deref(), Some("b"));
        assert_eq!(startup_options_branch("--heliosdb.branch=b").as_deref(), Some("b"));
        assert_eq!(
            startup_options_branch("-c search_path=app -c HELIOSDB.BRANCH=dev").as_deref(),
            Some("dev"),
            "the name is case-insensitive and other options are skipped"
        );
        assert_eq!(
            startup_options_branch("-c heliosdb.branch=a -c heliosdb.branch=b").as_deref(),
            Some("b"),
            "a repeated -c wins last, as in PostgreSQL"
        );
        assert_eq!(
            startup_options_branch(r"-c heliosdb.branch=my\ branch").as_deref(),
            Some("my branch")
        );
        assert_eq!(startup_options_branch("-c statement_timeout=5s"), None);
        assert_eq!(startup_options_branch(""), None);
        assert_eq!(startup_options_branch("-c"), None, "a dangling -c names nothing");
    }
}

/// Map an [`Error`] to the SQLSTATE the wire reports (D4 phase 1).
///
/// Pattern-matches the engine's existing message shapes (same approach as
/// the constraint sniffing that predates it); codes come from the shared
/// constants in [`crate::network::protocol::sqlstate`]. Phase 2 will carry
/// structured codes from the raise sites instead of sniffing text.
/// v01.4: the target of a `DEALLOCATE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DeallocateTarget {
    /// `DEALLOCATE ALL`.
    All,
    /// An unquoted name, matched as spelled and then folded to lower case.
    Bare(String),
    /// A double-quoted name, matched as spelled.
    Quoted(String),
}

pub fn sqlstate_for_error(error: &Error) -> &'static str {
    use crate::network::protocol::sqlstate;

    // Derived publication can fail after rows applied. Its nested cap or
    // serialization cause must not advertise a safe pre-write refusal/retry.
    if error.is_applied_publication_failure() {
        return sqlstate::SYSTEM_ERROR; // 58000
    }
    // A server-control statement outside an admin session (`crate::admin`),
    // or a statement the role may not run (the privilege gate), whatever error
    // kind carried the refusal out.
    if crate::admin::is_admin_required_error(error) || crate::privileges::gate::is_permission_error(error) {
        return sqlstate::INSUFFICIENT_PRIVILEGE; // 42501
    }
    // An error that carries its own SQLSTATE reports exactly that one.
    if let Some(code) = error.raised_sqlstate() {
        return Error::static_sqlstate(code);
    }

    match error {
        Error::ConstraintViolation(message) => {
            // A row outside its partition, or with no partition to go to: 23514.
            if crate::sql::partition::sqlstate_for_message(message) == Some("23514") {
                return sqlstate::CHECK_VIOLATION;
            }
            let lower = message.to_ascii_lowercase();
            // Checked first: real PostgreSQL reports an RLS policy violation as
            // 42501 insufficient_privilege, not a 235xx integrity code — and a
            // table name embedded in the message could otherwise contain one of
            // the keywords below. Raised by `EmbeddedDatabase::enforce_rls_with_check`
            // ("new row violates row-level security policy for table …").
            //
            // FOREIGN KEY is tested BEFORE unique, and BOTH are anchored on the
            // phrase their emitters actually write, because the FK message is
            // the only one here that interpolates USER DATA:
            //   `Foreign key constraint '<name>' violated: row references
            //    non-existent <table>(<cols>) = (<the offending values>)`
            // (src/lib.rs `check_fk_constraints_on_write`, the deferred COMMIT
            // check, and src/sql/constraints.rs). With the old bare
            // `contains("duplicate") || contains("unique")` arm sitting FIRST,
            // `INSERT INTO child VALUES (1, 'unique')` against a missing parent
            // reported 23505 unique_violation — so an ON CONFLICT retry loop
            // keyed on 23505 would retry forever against a dangling FK, and a
            // referenced table merely NAMED `unique_codes` did the same. The
            // unique emitters interpolate only a DDL identifier:
            // `Duplicate key value violates UNIQUE|PRIMARY KEY constraint "<n>"`
            // (storage/art_manager.rs, src/lib.rs). `foreign key violation` is
            // the second FK shape: `ArtIndexError::ForeignKeyViolation` Displays
            // as `Foreign key violation: …` (src/storage/art_index.rs) and
            // several sites wrap it with `constraint_violation(e.to_string())`.
            // sprinter 6bc4a4040eb7 (B3 fix pass): a MERGE BRANCH refused for a
            // key it would duplicate. Its message names the key's VALUES, free
            // text the wording arms below must not read, so it is anchored on
            // the emitter's const at the START of the message.
            if message.starts_with(crate::error::BRANCH_MERGE_DUPLICATE_KEY_MARKER) {
                return sqlstate::UNIQUE_VIOLATION; // 23505
            }
            // sprinter f32ba64c00a7: checked FIRST, anchored on the emitter's
            // own const (marker-const discipline), so no wording arm below can
            // claim it — `violates not-null constraint` contains neither
            // "duplicate key" nor "unique constraint", but it DOES read as a
            // generic constraint failure, and 23000 is what a driver reads as
            // "some integrity rule, unknown which". PostgreSQL reports a NULL
            // in a NOT NULL / PRIMARY KEY column as 23502, and an ORM branches
            // on 23502 to blame a missing field rather than a conflict.
            if message.contains(crate::error::NOT_NULL_VIOLATION_MARKER)
                || lower.contains("not null constraint violated")
                || lower.contains("cannot insert null into column")
                || (lower.contains("cannot set") && lower.contains("to null"))
            {
                sqlstate::NOT_NULL_VIOLATION // 23502
            } else if lower.contains("row-level security") {
                sqlstate::INSUFFICIENT_PRIVILEGE // 42501
            } else if lower.contains("foreign key constraint") || lower.contains("foreign key violation") {
                sqlstate::FOREIGN_KEY_VIOLATION // 23503
            } else if lower.contains("duplicate key") || lower.contains("unique constraint") {
                sqlstate::UNIQUE_VIOLATION // 23505
            } else if lower.contains("check") {
                sqlstate::CHECK_VIOLATION // 23514
            } else {
                sqlstate::INTEGRITY_CONSTRAINT_VIOLATION // 23000
            }
        }
        Error::SqlParse(_) => sqlstate::SYNTAX_ERROR, // 42601
        Error::TypeConversion(message) if message.contains("out of range") => {
            sqlstate::NUMERIC_VALUE_OUT_OF_RANGE // 22003
        }
        Error::TypeConversion(_) => sqlstate::DATATYPE_MISMATCH, // 42804
        // Typed write-write conflict (pessimistic row-lock timeout,
        // storage/lock_manager.rs): a retriable serialization failure, like the
        // string-sniffed first-committer-wins path below.
        Error::WriteConflict { .. } | Error::SerializationFailure { .. } => sqlstate::SERIALIZATION_FAILURE, // 40001
        // A commit the direct redo log has no room for, wrapped by the statement.
        Error::Transaction(message) | Error::Storage(message) | Error::QueryExecution(message)
            if message.contains(crate::error::REDO_LOG_FULL_MARKER) =>
        {
            sqlstate::INSUFFICIENT_RESOURCES // 53000
        }
        // Spec R5 decision 6: the write gate's ceiling (`Error::write_group_too_large`),
        // wrapped by a commit ("Commit failed: …") or a storage site on its way out.
        // Anchored on the emitter's const.
        Error::Transaction(message) | Error::Storage(message)
            if message.contains(crate::error::BRANCH_MATERIALIZE_TOO_LARGE_MARKER) =>
        {
            sqlstate::PROGRAM_LIMIT_EXCEEDED // 54000
        }
        Error::Transaction(message) => {
            let lower = message.to_ascii_lowercase();
            if lower.contains("serialization failure") {
                // First-committer-wins write-write conflict (R0.2):
                // drivers retry on serialization_failure.
                sqlstate::SERIALIZATION_FAILURE // 40001
            } else if lower.contains("deadlock") {
                // LockManager aborts the victim with "Deadlock detected for
                // transaction N" (storage/lock_manager.rs).
                sqlstate::DEADLOCK_DETECTED // 40P01
            } else if lower.starts_with("current transaction is aborted") {
                // HDB-008: the engine's aborted-transaction refusals — both the
                // 25P02 statement refusal (`Error::in_failed_transaction`) and
                // the embedded COMMIT refusal
                // (`Error::commit_of_failed_transaction`). Anchored on the
                // prefix the two shared consts in `src/error.rs` both start
                // with, not on a bare substring.
                sqlstate::IN_FAILED_SQL_TRANSACTION // 25P02
            } else if message.starts_with(crate::error::PHYSICAL_STANDBY_WRITE_REFUSED) {
                // Spec P1.4: a write refused by an `EmbeddedDatabase` serving a
                // physical standby (`Error::physical_standby_write_refused`) —
                // what PostgreSQL reports for a write on a hot standby.
                sqlstate::READ_ONLY_SQL_TRANSACTION // 25006
            } else if message.starts_with(crate::error::PRIMARY_FENCED_WRITE_REFUSED) {
                // Spec P5.1: a write on a primary a promoted standby fenced
                // (`Error::primary_fenced_write_refused`): read-only from
                // here on, like a hot standby.
                sqlstate::READ_ONLY_SQL_TRANSACTION // 25006
            } else if message.contains(crate::error::READ_ONLY_SQL_TRANSACTION_MARKER) {
                sqlstate::READ_ONLY_SQL_TRANSACTION // 25006
            } else if message.contains(crate::error::CANNOT_RUN_IN_TRANSACTION_BLOCK_MARKER)
                || message.contains("SET TRANSACTION ISOLATION LEVEL must be called before any query")
                || (message.starts_with("ALTER SYSTEM ")
                    && message.ends_with(crate::runtime_config::IN_TRANSACTION_BLOCK_MARKER))
            {
                // `ALTER SYSTEM` or `SET TRANSACTION` after first query or non-transactional utility inside a transaction block.
                sqlstate::ACTIVE_SQL_TRANSACTION // 25001
            } else if message.contains(crate::error::UNSUPPORTED_STATEMENT_KIND_MARKER)
                || message.contains("storage.time_travel_enabled")
            {
                sqlstate::FEATURE_NOT_SUPPORTED // 0A000
            } else {
                sqlstate::INVALID_TRANSACTION_STATE // 25000
            }
        }
        // Spec P5.1: the write gate's fence refusal, wrapped by a storage
        // site on its way out (`Error::is_primary_fenced_write_refusal`).
        Error::Storage(message) if message.contains(crate::error::PRIMARY_FENCED_WRITE_REFUSED) => {
            sqlstate::READ_ONLY_SQL_TRANSACTION // 25006
        }
        Error::Protocol(_) => sqlstate::PROTOCOL_VIOLATION, // 08P01
        Error::QueryTimeout(_) | Error::QueryCancelled(_) => sqlstate::QUERY_CANCELED, // 57014
        // Catalog/executor errors surface as QueryExecution with stable
        // message shapes ("Table 'x' does not exist", "Column 'x' not
        // found", "Table 'x' already exists", "Unknown scalar function").
        Error::QueryExecution(message) => sqlstate_for_query_execution_message(message),
        // Spec P1.3: a physical standby that is not ready
        // (`StandbySnapshot::not_ready_error`). `Generic`, so the wire message
        // is exactly `standby is not ready: <state> (cursor X, primary Y)`;
        // 55000 is what a proxy's health check keys on, never XX000. Anchored
        // on the emitter's const (marker-const discipline).
        Error::Generic(message) if message.starts_with(crate::error::STANDBY_NOT_READY) => {
            sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE // 55000
        }
        // Spec P5.1: `heliosdb_require_ready()` on a fenced primary.
        Error::Generic(message) if message.starts_with(crate::error::PRIMARY_FENCED_NOT_READY) => {
            sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE // 55000
        }
        // Spec P5.2 §2: `pg_promote` reached the evaluator (inside another
        // statement, or through the embedded API).
        Error::Generic(message) if message.starts_with(crate::error::PG_PROMOTE_SERVER_ONLY) => {
            sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE // 55000
        }
        Error::Generic(message) if message.starts_with(crate::error::HA_SERVER_ONLY) => {
            sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE // 55000
        }
        _ => sqlstate::INTERNAL_ERROR, // XX000
    }
}

/// Does this message name an INDEX as its subject?
///
/// SHAPE, not a bare substring. Every index error this engine emits QUOTES the
/// index name immediately after the noun:
///
/// * `index "i" does not exist`              — `ddl::handle_drop_index`
/// * `Index 'i' not found` / `does not exist` — `VectorIndexManager`
/// * `Index 'i' already exists`               — CREATE INDEX, HNSW branch
/// * `ART index 'i' already exists`           — `create_art_secondary_index`
/// * `Failed to drop ART index 'i': …`        — `ddl::handle_drop_index`
///
/// so the noun must be followed by a space and a quote. A bare
/// `lower.contains("index")` matched the index NAME inside somebody else's
/// object name instead, and — sitting ahead of the table/relation rules — it
/// hijacked every relation error about a table whose name merely CONTAINS
/// "index": `Table 'search_index' does not exist` became 42704 undefined_object
/// instead of 42P01 undefined_table, and `Table 'pg_indexes' already exists`
/// became 42710 instead of 42P07. Drivers and migration tools branch on exactly
/// 42P01/42P07 (psycopg/Django `UndefinedTable`, Rails/sqlx idempotent
/// migrations), so that silently changed a driver-facing contract.
///
/// That is the marker-substring class this repo has now fixed three times: the
/// `is_catalog_query` marker-list audit, the v4.6.1
/// `version()`/`current_database()`/`current_user` statement hijack (0c27a30),
/// and this. Anchor on the shape the emitter actually produces.
///
/// The table/relation exclusion is deliberate belt-and-braces: it makes the
/// classification independent of ARM ORDER as well as of the substring, so
/// moving these arms could not silently reintroduce the hijack either.
fn message_names_an_index(lower: &str) -> bool {
    (lower.contains("index \"") || lower.contains("index '")) && !lower.contains("table") && !lower.contains("relation")
}

/// Does this message name a ROLE as its subject?
///
/// SHAPE, not a bare substring — same rule as [`message_names_an_index`], and
/// the same reason. All nine PG-reachable role emitters live in
/// `src/sql/executor/mod.rs` and every one of them DOUBLE-quotes the name:
///
/// ```text
/// role "r" is reserved and cannot be created        CREATE ROLE   :4049
/// role "r" already exists                           CREATE ROLE   :4056
/// cannot alter built-in role "r"                    ALTER ROLE    :4091
/// role "r" does not exist                           ALTER ROLE    :4095
/// cannot drop built-in role "r"                     DROP ROLE     :4140
/// role "r" does not exist                           DROP ROLE     :4146
/// role "r" cannot be dropped because some objects…  DROP ROLE     :4154  (2BP01 arm, first)
/// role "r" does not exist                           GRANT         :4177
/// role "r" does not exist                           REVOKE        :4213
/// ```
///
/// There is NO unquoted variant, so anchoring cannot demote any of them to
/// `XX000` — the degradation that would be strictly worse for a driver than the
/// wrong-but-specific code this replaces. (`src/main.rs`'s
/// `Unknown replication role: '…'` is CLI argument validation and
/// `src/replication/role_manager.rs` raises `Error::Replication`; neither ever
/// reaches this mapper.) The single-quote spelling is accepted too so a future
/// emitter following the `Table 'x'` house style is still classified.
///
/// The bug being fixed: a bare `lower.contains("role")` matched the role NOUN
/// inside somebody else's OBJECT NAME. `roles` / `user_roles` are ordinary table
/// names (Rails, Django and Supabase schemas all ship them), so
/// `Table 'roles' does not exist` returned 42704 undefined_object instead of
/// 42P01 undefined_table; and because these arms precede the column arm,
/// `Column 'user_role' not found` returned 42704 instead of 42703. Shipped live
/// in v4.20.0.
///
/// The table/relation exclusion is the same belt-and-braces as the index helper
/// (no role emitter mentions either word), making the classification independent
/// of arm order. Documented edge: a role literally NAMED `table` would trip the
/// exclusion. Pathological, and preferable to the hijack.
fn message_names_a_role(lower: &str) -> bool {
    (lower.contains("role \"") || lower.contains("role '")) && !lower.contains("table") && !lower.contains("relation")
}

/// Does this message name a FUNCTION as its subject?
///
/// Emitter audit (8 sites), and note the **deliberate absence of a
/// table/relation exclusion**:
///
/// ```text
/// Function 'f' already exists                src/sql/functions.rs:81
/// Function 'f' does not exist                src/sql/functions.rs:165, :228
/// Table function 'f' not supported           src/sql/planner.rs:2927      (no token → XX000, unchanged)
/// Function 'f' not supported in RLS …        src/tenant/expression.rs:571 (no token → XX000, unchanged)
/// Unknown scalar function: f                 src/sql/evaluator.rs:1194    ← UNQUOTED
/// Unknown window function: f                 src/sql/planner.rs:3833      ← UNQUOTED
/// Unknown table function: f                  src/sql/executor/scan.rs:3012← UNQUOTED, and says "table"
/// ```
///
/// The `function: ` alternative exists for the three UNQUOTED emitters — the
/// first of which, `Unknown scalar function`, is the single most common function
/// error a driver will ever see. Without it they would fall through to `XX000`.
/// And `Unknown table function: f` is exactly why this helper must NOT copy the
/// index helper's `!contains("table")` guard: that guard would demote a genuine
/// 42883 to `XX000`.
///
/// Ordering still defeats the hijack: `Table 'functions' does not exist`
/// contains `functions'`, not `function '` / `function "` / `function: `.
fn message_names_a_function(lower: &str) -> bool {
    lower.contains("function '") || lower.contains("function \"") || lower.contains("function: ")
}

/// Does this message name a COLUMN as its subject?
///
/// All 25 emitters single-quote the name — `Column 'c' not found`,
/// `Column 'c' not found in table 't'`, `Column 'c' does not exist in table 't'`,
/// `Column 'c' already exists in table 't'`, `ON CONFLICT DO UPDATE: column 'c'
/// not found` (src/lib.rs, src/sql/evaluator.rs, src/sql/type_inference.rs,
/// src/sql/executor/{ddl,aggregate}.rs, src/storage/{catalog,mv_incremental}.rs,
/// src/tenant/expression.rs). The only unquoted "column" texts are the
/// `Column index N out of bounds …` family and `Columnar scan requested
/// non-columnar column x.y`, which carry no not-found/unknown/already-exists
/// token and so are unreachable by these arms — before and after.
/// `src/storage/catalog.rs:1230`'s unquoted "column x.y not found" is a
/// `tracing::warn!`, never an `Error`.
///
/// **No table/relation exclusion**, and that is deliberate: column errors
/// legitimately name their table. What defeats the hijack is the required SPACE
/// before the quote plus arm order — `Table 'columns' does not exist` contains
/// `columns'`, and `Table 'column' does not exist` contains `column'`; neither
/// is `column '`.
fn message_names_a_column(lower: &str) -> bool {
    lower.contains("column '") || lower.contains("column \"")
}

/// Classify a `QueryExecution` message into a SQLSTATE.
///
/// Order matters: function and column shapes are checked before table
/// shapes because messages like `Column 'c' not found in table 't'`
/// mention both.
///
/// Every object-noun arm below now anchors on the SHAPE its emitters actually
/// produce ([`message_names_a_role`], [`message_names_a_function`],
/// [`message_names_a_column`], [`message_names_an_index`]) rather than on a bare
/// `contains(<noun>)`, and each helper carries its own emitter audit. That
/// audit is the load-bearing part: an emitter missed by an anchor degrades from
/// a wrong-but-specific code to `XX000 internal_error`, which is WORSE for a
/// driver (poolers and HA proxies treat XX000 as a server fault).
///
/// # Known gaps (recorded, deliberately NOT fixed here)
///
/// * `sequence "s" does not exist` (`Executor::acl_missing_object_error`,
///   src/sql/executor/mod.rs) matches no arm and returns XX000. Separate noun,
///   separate audit.
/// * `NOT NULL constraint violated: …` / `PRIMARY KEY constraint 'c' violated:
///   NULL value` report 23000 rather than 23502. (They route through the
///   `ConstraintViolation` arm of [`sqlstate_for_error`], not this function.)
///   `sqlstate::NOT_NULL_VIOLATION` is no longer caller-less: sprinter
///   f32ba64c00a7's NULL-PK refusal spells PostgreSQL's own
///   `null value in column "…" … violates not-null constraint` and that arm
///   keys 23502 on it. Restating the two messages above in the same shape would
///   fold them in too — a separate item, since several tests pin their wording.
/// * `Division by zero` is answered as 22012, as PostgreSQL does (a routine's
///   `WHEN division_by_zero` handler depends on it).
fn sqlstate_for_query_execution_message(message: &str) -> &'static str {
    // Trigger errors carry their class in the message: RAISE EXCEPTION (its
    // own SQLSTATE or P0001), the nesting limit, a refused trigger form or
    // write route, a function a trigger runs. One emitter module each.
    if let Some(code) = crate::sql::trigger_exec::sqlstate_for_message(message) {
        return code;
    }
    #[cfg(feature = "oads")]
    if let Some(code) = crate::oads::core::error::sqlstate_for_message(message) {
        return code;
    }
    if message.contains(crate::trigger_runtime::TRIGGER_DEPENDS_MARKER) {
        return "2BP01";
    }
    use crate::network::protocol::sqlstate;

    if let Some(code) = crate::rls::sqlstate_for_message(message) {
        return code;
    }
    if message.contains(crate::error::APPLIED_PUBLICATION_FAILURE_MARKER) {
        return sqlstate::SYSTEM_ERROR; // 58000, before nested cause markers
    }
    if message.contains(crate::error::READ_ONLY_SQL_TRANSACTION_MARKER) {
        return sqlstate::READ_ONLY_SQL_TRANSACTION; // 25006
    }
    if message.contains(crate::error::CANNOT_RUN_IN_TRANSACTION_BLOCK_MARKER) {
        return sqlstate::ACTIVE_SQL_TRANSACTION; // 25001
    }
    if message.contains("storage.time_travel_enabled") {
        return sqlstate::FEATURE_NOT_SUPPORTED; // 0A000
    }

    // An index expression or predicate that is not immutable: 42P17
    // invalid_object_definition, as PostgreSQL reports it.
    if message.contains(crate::storage::index_form::NOT_IMMUTABLE_MARKER) {
        return sqlstate::INVALID_OBJECT_DEFINITION; // 42P17
    }

    // The refusals of partitioning DDL carry their own markers.
    match crate::sql::partition::sqlstate_for_message(message) {
        Some("42P17") => return sqlstate::INVALID_OBJECT_DEFINITION,
        Some("0A000") => return sqlstate::FEATURE_NOT_SUPPORTED,
        Some("42809") => return sqlstate::WRONG_OBJECT_TYPE,
        Some("23514") => return sqlstate::CHECK_VIOLATION,
        Some("55000") => return sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE,
        _ => {}
    }

    // Generated columns: a direct write, and an expression PostgreSQL refuses.
    if message.contains(crate::generated_columns::GENERATED_COLUMN_WRITE_MARKER) {
        return sqlstate::GENERATED_ALWAYS; // 428C9
    }
    if message.contains(crate::generated_columns::GENERATION_EXPRESSION_INVALID_MARKER) {
        return sqlstate::INVALID_OBJECT_DEFINITION; // 42P17
    }
    let lower = message.to_ascii_lowercase();
    if lower.starts_with("division by zero") {
        return sqlstate::DIVISION_BY_ZERO; // 22012
    }
    if lower.contains("integer out of range") || lower.contains("arithmetic overflow") {
        return sqlstate::NUMERIC_VALUE_OUT_OF_RANGE; // 22003
    }
    if lower.starts_with("cannot cast '") {
        if lower.contains("number too large") || lower.contains("number too small") || lower.contains("out of range") {
            return sqlstate::NUMERIC_VALUE_OUT_OF_RANGE; // 22003
        }
        if lower.contains(" to date") || lower.contains(" to time") || lower.contains(" to timestamp") {
            return sqlstate::INVALID_DATETIME_FORMAT; // 22007
        }
        return sqlstate::INVALID_TEXT_REPRESENTATION; // 22P02
    }
    let not_found = lower.contains("not found") || lower.contains("does not exist") || lower.contains("doesn't exist");

    // GH#28: PostgreSQL's own wording for a postmaster-scoped parameter
    // (`SET authentication_timeout`, `SET max_connections`) and for a value
    // that does not parse as the parameter's type. Emitted by
    // `EmbeddedDatabase::try_handle_session_timeout_guc` and
    // `SessionSettings::set`, so every family (simple, extended, REST) agrees.
    if lower.contains("cannot be changed now") {
        return sqlstate::CANT_CHANGE_RUNTIME_PARAM; // 55P02
    }
    if lower.starts_with("invalid value for parameter") {
        return sqlstate::INVALID_PARAMETER_VALUE; // 22023
    }
    // Spec R5.3 (review F17): a sequence parameter out of range, anchored on the
    // emitter's const (`Error::sequence_parameter_invalid`).
    if message.contains(crate::error::SEQUENCE_PARAMETER_INVALID_MARKER) {
        return sqlstate::INVALID_PARAMETER_VALUE; // 22023
    }
    // GH#40: PostgreSQL's NOTIFY / pg_notify refusals (payload of 8000 bytes or
    // more, empty or over-long channel name).
    if crate::notify::is_invalid_parameter_message(message) {
        return sqlstate::INVALID_PARAMETER_VALUE; // 22023
    }
    // A name the system dictionary keeps, and DDL on an engine-owned table.
    // Anchored on the one emitter of each (`sql::dict::reserved`).
    if message.contains(crate::sql::dict::reserved::RESERVED_NAME_MARKER) {
        return sqlstate::RESERVED_NAME; // 42939
    }
    if message.contains(crate::sql::dict::reserved::ENGINE_OWNED_MARKER) {
        return sqlstate::INSUFFICIENT_PRIVILEGE; // 42501
    }
    // sprinter 6dc0cc115db9: `lastval()` before any `nextval()` in this session.
    // PostgreSQL reports 55000 object_not_in_prerequisite_state, and a DB-API
    // shim branches on it to decide that `cursor.lastrowid` is simply unknown
    // rather than that the connection is broken — which is what the XX000
    // internal_error this would otherwise degrade to means to a pooler. Anchored
    // on the emitter's const (`session::scoped`), marker-const discipline.
    if message.contains(crate::session::scoped::LASTVAL_UNDEFINED_MESSAGE) {
        return sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE; // 55000
    }
    // sprinter 7903b7111cb4: `currval('s')` before this SESSION has advanced `s`.
    // Same PostgreSQL class as `lastval()` above, and the same reason a driver
    // needs it: 55000 says "you have not called nextval yet", XX000 says "the
    // backend is broken". Anchored on the prefix because the emitter interpolates
    // the sequence name (`session::scoped::currval_undefined_message`).
    if message.contains(crate::session::scoped::CURRVAL_UNDEFINED_PREFIX) {
        return sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE; // 55000
    }
    // v01.4: an unknown prepared statement name (SQL DEALLOCATE / EXECUTE, wire
    // Bind / Describe). Anchored on the emitter's prefix and suffix.
    if crate::Error::is_prepared_statement_missing_message(message) {
        return sqlstate::INVALID_SQL_STATEMENT_NAME; // 26000
    }
    // Spec P1.3: a physical standby that is not ready (`heliosdb_require_ready()`
    // and the read guard). 55000 is the code a proxy's health check keys on to
    // take the node out of its read set — never XX000, which reads as a broken
    // backend. Anchored on the emitter's const (marker-const discipline).
    if message.contains(crate::error::STANDBY_NOT_READY) {
        return sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE; // 55000
    }
    // Spec P5.1: a fenced primary — not ready (55000), and read-only for
    // every write (25006) — however the executor wrapped the refusal.
    if message.contains(crate::error::PRIMARY_FENCED_NOT_READY) {
        return sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE; // 55000
    }
    if message.contains(crate::error::PRIMARY_FENCED_WRITE_REFUSED) {
        return sqlstate::READ_ONLY_SQL_TRANSACTION; // 25006
    }
    // Spec R5.1: a table's writer lock not obtained in time. PostgreSQL's own class for
    // `lock_timeout`. Anchored on the emitters' const and checked early: the message
    // names the table and the statement holding it, which are free text.
    if message.contains(crate::error::TABLE_LOCK_TIMEOUT_MARKER)
        || message.contains(crate::error::ROW_LOCK_TIMEOUT_MARKER)
    {
        return sqlstate::LOCK_NOT_AVAILABLE; // 55P03
    }
    // sprinter d03de7fc3b22: a tenant that has spent its `max_qps` budget (or its
    // `max_storage_bytes`) is OUT OF A RESOURCE, not broken. PostgreSQL has no
    // exact per-tenant equivalent; 53400 `configuration_limit_exceeded` is the
    // honest neighbour in class 53 `insufficient_resources`, and it is what a
    // client can retry or back off on. This used to fall through to the `XX000
    // internal_error` catch-all at the bottom of this function, which PgBouncer,
    // pgpool and every HA proxy read as a broken backend — so a healthy
    // connection that hit its own rate limit risked being evicted from the pool.
    // Anchored on the emitters' marker const (marker-const discipline), matched
    // case-insensitively so both "Tenant quota exceeded: …" and the storage
    // path's "Storage quota exceeded: …" classify the same way.
    //
    // Checked BEFORE the wording arms below: the limiter's message names the
    // tenant, and a tenant id is free text.
    if message.contains(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE) {
        return sqlstate::ADMIN_SHUTDOWN; // 57P01
    }
    if message.contains(crate::session::role_limits::CONFIGURATION_LIMIT_EXCEEDED_MARKER) {
        return sqlstate::CONFIGURATION_LIMIT_EXCEEDED; // 53400
    }
    if message.contains("audit log is not writable") {
        return sqlstate::IO_ERROR; // 58030
    }
    if lower.contains(crate::TENANT_QUOTA_EXCEEDED_MARKER) {
        return sqlstate::CONFIGURATION_LIMIT_EXCEEDED; // 53400
    }
    // sprinter 6bc4a4040eb7 (phase B1): a branch that cannot be bound (unknown,
    // dropped or merged), and a session whose bound branch has since gone, are
    // PostgreSQL's "that database does not exist" — 3D000 invalid_catalog_name,
    // the code a connection to a missing database gets. `DROP BRANCH` of the
    // session's own branch is PostgreSQL's `cannot drop the currently open
    // database`, 55006 object_in_use. Anchored on the emitters' consts
    // (`crate::error`) and checked before the wording arms: the messages name
    // the branch, and a branch name is free text.
    if message.contains(crate::error::BRANCH_NOT_ACTIVE_MARKER)
        || message.contains(crate::error::BRANCH_BINDING_GONE_MARKER)
    {
        return sqlstate::INVALID_CATALOG_NAME; // 3D000
    }
    if message.contains(crate::error::BRANCH_IN_USE_MARKER)
        || message.contains(crate::error::BRANCH_BUSY_MARKER)
        || message.contains(crate::error::BRANCH_CLOSING_MARKER)
    {
        return sqlstate::OBJECT_IN_USE; // 55006
    }
    // sprinter 6bc4a4040eb7 (B4): a branch with a child, an anchor whose rows cannot be
    // read, and a table name a row's key cannot hold.
    if message.contains(crate::error::BRANCH_HAS_CHILD_MARKER) {
        return sqlstate::DEPENDENT_OBJECTS_STILL_EXIST; // 2BP01
    }
    if message.contains(crate::error::BRANCH_ANCHOR_UNREADABLE_MARKER) {
        return sqlstate::FEATURE_NOT_SUPPORTED; // 0A000
    }
    if message.contains(crate::error::TABLE_NAME_HOLDS_COLON_MARKER) {
        return sqlstate::INVALID_NAME; // 42602
    }
    // sprinter 6bc4a4040eb7 (B2): a main-only write path refused on a branch
    // (0A000), and a branch switch inside a transaction (25001).
    if message.contains(crate::error::BRANCH_WRITE_UNSUPPORTED_MARKER)
        || message.contains(crate::error::BRANCH_STATEMENT_UNSUPPORTED_MARKER)
    {
        return sqlstate::FEATURE_NOT_SUPPORTED; // 0A000
    }
    if message.contains(crate::error::BRANCH_SWITCH_IN_TRANSACTION_MARKER) {
        return sqlstate::ACTIVE_SQL_TRANSACTION; // 25001
    }
    // sprinter 6bc4a4040eb7 (B3): a schema statement refused on a branch
    // carries the B2 marker above (0A000); a MERGE BRANCH whose schema changes
    // cannot be carried into the target (the target changed the same table
    // since) is refused before it merges anything — 55000.
    if message.contains(crate::error::BRANCH_MERGE_SCHEMA_REFUSED_MARKER) {
        return sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE; // 55000
    }
    // sprinter 6bc4a4040eb7 (B3 fix pass): an unfinished merge (what it refuses,
    // and the merge that stopped) and a table another transaction has written.
    if message.contains(crate::error::BRANCH_MERGE_PENDING_MARKER)
        || message.contains(crate::error::BRANCH_MERGE_BUSY_MARKER)
        || message.contains(crate::error::BRANCH_MERGE_KEY_CLAIMED_MARKER)
        || message.contains(crate::error::BRANCH_SCHEMA_RUNNING_MARKER)
        || message.contains(crate::error::BRANCH_TABLE_BUSY_MARKER)
    {
        return sqlstate::OBJECT_IN_USE; // 55006
    }
    if message.contains(crate::error::BRANCH_MATERIALIZE_TOO_LARGE_MARKER)
        || message.contains(crate::error::ATOMIC_REWRITE_TOO_LARGE_MARKER)
    {
        return sqlstate::PROGRAM_LIMIT_EXCEEDED; // 54000
    }
    // Spec R5.2: a row its row description cannot describe, and a schema
    // statement the transaction's own staged rows cannot follow.
    if message.contains(crate::error::ROW_DESCRIPTION_MISMATCH_MARKER)
        || message.contains(crate::error::DDL_OVER_STAGED_ROWS_MARKER)
        || message.contains(crate::error::ROWS_OF_RENAMED_TABLE_MARKER)
        || message.contains(crate::error::EXPLAIN_ANALYZE_UNSUPPORTED_MARKER)
    {
        return sqlstate::FEATURE_NOT_SUPPORTED; // 0A000
    }
    // GH#28 (c2): `SET LOCAL idle_session_timeout` /
    // `idle_in_transaction_session_timeout` is refused rather than silently
    // widened to the session. Marker const owned by the single emitter
    // (`EmbeddedDatabase::try_handle_session_timeout_guc`).
    if message.contains(crate::SET_LOCAL_TIMEOUT_GUC_UNSUPPORTED) {
        return sqlstate::FEATURE_NOT_SUPPORTED; // 0A000
    }

    // Batch C (sprinter e143ae12ea2d): a statement kind the planner has no arm
    // for (`Planner::statement_to_plan`'s final arm). Parsed fine, simply not
    // implemented — PostgreSQL's own class for that is 0A000, NOT the XX000
    // internal_error this used to report, which PgBouncer / pgpool and HA
    // proxies read as a broken backend. Marker const owned by the single
    // emitter; the MySQL wire's `map_error_code` anchors on the same one.
    if message.contains(crate::error::UNSUPPORTED_STATEMENT_KIND_MARKER) {
        return sqlstate::FEATURE_NOT_SUPPORTED; // 0A000
    }

    // Batch C (sprinter 59b989cf7d7e): `SHOW <name>` for a GUC this server does
    // not know, and `current_setting('<name>')` for the same (the evaluator
    // spells it with single quotes; both start with PostgreSQL's own wording).
    // PostgreSQL reports 42704 undefined_object — `guc.c`'s
    // `unrecognized configuration parameter "x"` — and psql, JDBC and every
    // pooler that probes optional GUCs branch on it. Anchored on the shared
    // prefix const; without this arm the refusal degraded to XX000.
    if lower.starts_with(UNRECOGNIZED_GUC_PREFIX) {
        return sqlstate::UNDEFINED_OBJECT; // 42704
    }

    // Spec 03: the advisory family refuses the session-scope half on a
    // session-less execution path (REST/BaaS, MCP, the embedded funnel, the
    // REPL) because there is no connection to own or release the lock. That is
    // `0A000 feature_not_supported`, not `XX000 internal_error` — poolers and
    // HA proxies read XX000 as a server fault and may drop the backend. The
    // marker is a const owned by the single emitter, so the two cannot drift.
    if lower.contains(crate::advisory_lock::UNSCOPED_ADVISORY_MARKER) {
        return sqlstate::FEATURE_NOT_SUPPORTED; // 0A000
    }

    // GH#23: a binary-format cell the column's DECLARED type cannot represent
    // (`codec::encode_binary`). PostgreSQL's class for "the bytes cannot be
    // produced/consumed in binary" is 22P03 invalid_binary_representation.
    // Same marker-const discipline as the advisory arm above; checked before
    // the shape-anchored arms because the message names the declared type.
    if lower.contains(super::codec::INVALID_BINARY_REPRESENTATION_MARKER) {
        return sqlstate::INVALID_BINARY_REPRESENTATION; // 22P03
    }

    // GH#23 candidate 3: an aggregate / window function in a RETURNING list is
    // refused at bind time (`sql::returning::ReturningProjection::bind`) with
    // PostgreSQL's own wording, and PostgreSQL's own classes: 42803
    // grouping_error for the aggregate, 42P20 windowing_error for the window
    // call. Anchored on the emitter's consts (same discipline as the two
    // marker arms above) and checked before the shape arms: the wording says
    // "functions", which `message_names_a_function` does not match, but the
    // ordering keeps that independent of the anchors.
    if message.contains(crate::sql::returning::AGGREGATE_IN_RETURNING) {
        return sqlstate::GROUPING_ERROR; // 42803
    }
    if message.contains(crate::sql::returning::WINDOW_IN_RETURNING) {
        return sqlstate::WINDOWING_ERROR; // 42P20
    }
    // An aggregate's `FILTER (WHERE …)`: the four refusals the planner raises
    // in PostgreSQL's wording (`sql::planner`), in PostgreSQL's classes.
    if message.contains(crate::sql::planner::AGGREGATE_IN_FILTER) {
        return sqlstate::GROUPING_ERROR; // 42803
    }
    if message.contains(crate::sql::planner::WINDOW_IN_FILTER) {
        return sqlstate::WINDOWING_ERROR; // 42P20
    }
    // v01.7: a LIKE pattern ending in its escape character, or an ESCAPE
    // clause that is not one character.
    if message.contains(crate::sql::like_match::LIKE_PATTERN_ENDS_WITH_ESCAPE)
        || message.contains(crate::sql::like_match::INVALID_ESCAPE_STRING)
    {
        return sqlstate::INVALID_ESCAPE_SEQUENCE; // 22025
    }
    if message.contains(crate::sql::planner::QUANTIFIED_UNSUPPORTED) {
        return sqlstate::FEATURE_NOT_SUPPORTED; // 0A000
    }
    if message.contains(crate::sql::planner::FILTER_ON_NON_AGGREGATE_WINDOW)
        || message.contains("cannot truncate a table referenced in a foreign key constraint")
    {
        return sqlstate::FEATURE_NOT_SUPPORTED; // 0A000
    }
    if message.contains(crate::sql::planner::FILTER_ON_NON_AGGREGATE_PREFIX) {
        return sqlstate::WRONG_OBJECT_TYPE; // 42809
    }

    // GH#29: plan-time name resolution (`sql::scope`). The 42703 / 42P01
    // refusals land on the shape arms below unchanged (`Column "…" does not
    // exist`, `relation "…" does not exist (missing FROM-clause entry …)`);
    // these three have no not-found token and would otherwise degrade to
    // XX000. Anchored on the emitter's consts — marker-const discipline.
    // (c2, 4c): the duplicate-alias arm needs BOTH halves of the message —
    // the trailing phrase alone is a substring of the CTAS refusal
    // `column "x" specified more than once`, which must not become 42712.
    if crate::sql::scope::is_duplicate_range_entry(message) {
        return sqlstate::DUPLICATE_ALIAS; // 42712
    }
    if message.contains(crate::sql::scope::AMBIGUOUS_COLUMN_REFERENCE) {
        return sqlstate::AMBIGUOUS_COLUMN; // 42702
    }
    // GH#29 (c5, m6): `operator does not exist: text + integer` — checked
    // before the generic `does not exist` arms below, which would read the
    // message as an unknown relation.
    if message.contains(crate::sql::scope::UNDEFINED_OPERATOR) {
        return sqlstate::UNDEFINED_FUNCTION; // 42883
    }
    if message.contains(crate::sql::scope::MATERIALIZED_VIEW_DERIVED_ALIAS_UNSUPPORTED) {
        return sqlstate::FEATURE_NOT_SUPPORTED; // 0A000
    }
    // GH#29 (c6, m1): a correlated scalar subquery in a JOIN's ON condition.
    if message.contains(crate::sql::scope::CORRELATED_JOIN_SUBQUERY_UNSUPPORTED) {
        return sqlstate::FEATURE_NOT_SUPPORTED; // 0A000
    }
    if message.contains(crate::sql::scope::DERIVED_COLUMN_LIST_TOO_LONG) {
        return sqlstate::INVALID_COLUMN_REFERENCE; // 42P10
    }

    // HC4 role/ACL mappings, checked BEFORE the table/relation rules: the role
    // errors deliberately avoid the words "table"/"relation" so they cannot be
    // mis-mapped, but ordering makes that independent of message wording.
    if lower.contains("no unique or exclusion constraint matching") {
        // `INSERT … ON CONFLICT (<cols>)` whose target matches no unique
        // constraint (`Planner::validate_conflict_target`). PostgreSQL reports
        // 42P10 invalid_column_reference and ORMs branch on it, so it is checked
        // FIRST: the message names neither a table nor a column in the shapes
        // the arms below anchor on, and would otherwise degrade to XX000
        // internal_error — which poolers and HA proxies read as a server fault.
        sqlstate::INVALID_COLUMN_REFERENCE // 42P10
    } else if lower.contains("there is no primary key for referenced table") {
        // DDL-time foreign-key defaulting (GH#27,
        // `EmbeddedDatabase::validate_fk_reference`): a list-less `REFERENCES t`
        // against a key-less `t`. PostgreSQL reports 42704 undefined_object
        // here (tablecmds.c `transformFkeyGetPrimaryKey`) — NOT 42830, which
        // it reserves for arity and "no unique constraint matching given keys".
        // Checked ahead of the table/relation arms: the message contains
        // "table" but no not-found token, so it would otherwise degrade to XX000.
        sqlstate::UNDEFINED_OBJECT // 42704
    } else if lower.contains("number of referencing and referenced columns for foreign key disagree") {
        // Referencing/referenced column-count mismatch (GH#27): PostgreSQL
        // reports 42830 invalid_foreign_key (tablecmds.c). Same ordering reason
        // as the arm above.
        sqlstate::INVALID_FOREIGN_KEY // 42830
    } else if lower.contains("there is no unique constraint matching given keys for referenced table") {
        // sprinter fb9aec923da8: the OTHER 42830 the comment above reserves —
        // a foreign key whose referenced column set is neither the parent's
        // PRIMARY KEY nor covered by a UNIQUE constraint or index
        // (`EmbeddedDatabase::validate_fk_reference`). PostgreSQL's own
        // wording (tablecmds.c `transformFkeyCheckAttrs`).
        //
        // Distinct from the ON CONFLICT arm at the top of this chain ("no
        // unique OR EXCLUSION constraint matching …", 42P10): different
        // statement, different code, and that arm is checked first, so the two
        // cannot be confused. Checked ahead of the table/relation arms for the
        // same reason as the two above — the message names a table but carries
        // no not-found token, so it would otherwise degrade to XX000.
        sqlstate::INVALID_FOREIGN_KEY // 42830
    } else if lower.contains("cannot be dropped because some objects depend")
        // `DROP INDEX` on a PK/UNIQUE/FK backing index, worded the way
        // PostgreSQL words it ("cannot drop index … because constraint …
        // requires it"), or an inherited partition index / trigger.
        || lower.contains("because constraint")
        || (lower.contains("cannot drop index") && lower.contains("because index") && lower.contains("requires it"))
        || (lower.contains("cannot drop trigger") && lower.contains("because trigger") && lower.contains("requires it"))
    {
        sqlstate::DEPENDENT_OBJECTS_STILL_EXIST // 2BP01
    } else if crate::EmbeddedDatabase::is_savepoint_not_found(message) {
        // sprinter 37a5968e7698: `savepoint "s1" does not exist` — PostgreSQL's
        // own wording AND its own class for `RELEASE` / `ROLLBACK TO` on a name
        // that is not established in the CURRENT transaction. Checked ahead of
        // every `not_found` arm below, which would otherwise read the trailing
        // "does not exist" as an undefined table. Anchored on the emitter's
        // marker consts (marker-const discipline): ONE emitter,
        // `EmbeddedDatabase::savepoint_not_found`.
        //
        // Before this item the message was `Savepoint 'x' does not exist` and a
        // driver saw an undefined-relation class for a savepoint mistake — and
        // JDBC / Prisma branch on 3B001 to decide whether a nested transaction
        // can still be retried.
        sqlstate::INVALID_SAVEPOINT_SPECIFICATION // 3B001
    } else if lower.starts_with("constraint \"") && lower.contains("already exists") {
        // `constraint "x" for relation "t" already exists` (ALTER TABLE ADD
        // CONSTRAINT, src/lib.rs) — PostgreSQL's own 42710, not the generic
        // 42P07 the `(table||relation) && already exists` arm below would
        // give it (the message also contains "relation"). Checked ahead of
        // every other arm in this function for that reason.
        sqlstate::DUPLICATE_OBJECT // 42710
    } else if lower.starts_with("set ") && lower.contains("= default on a serial column is not supported") {
        // `SET <col> = DEFAULT on a serial column is not supported`
        // (column_default_for_update, src/sql/planner.rs) — a deliberate
        // refusal, not an internal fault.
        sqlstate::FEATURE_NOT_SUPPORTED // 0A000
    } else if message.contains(crate::privileges::statement::DEPENDENT_PRIVILEGES_EXIST) {
        "2BP01" // dependent_objects_still_exist
    } else if message_names_a_role(&lower) && lower.contains(crate::privileges::statement::ROLE_MEMBERSHIP_CYCLE) {
        "42P17" // invalid_object_definition: a role grant that closes a cycle
    } else if message_names_a_role(&lower) && (lower.contains("is reserved") || lower.contains("built-in role")) {
        sqlstate::INSUFFICIENT_PRIVILEGE // 42501
    } else if message_names_a_role(&lower) && lower.contains("already exists") {
        sqlstate::DUPLICATE_OBJECT // 42710
    } else if message_names_a_role(&lower) && not_found {
        sqlstate::UNDEFINED_OBJECT // 42704
    } else if message_names_a_function(&lower) && lower.contains("already exists") {
        // `Function 'f' already exists` (src/sql/functions.rs:81) used to fall
        // through to XX000: it names no table, so neither the table arm nor any
        // other matched it.
        sqlstate::DUPLICATE_FUNCTION // 42723
    } else if message_names_a_function(&lower) && (not_found || lower.contains("unknown")) {
        sqlstate::UNDEFINED_FUNCTION // 42883
    } else if message_names_a_column(&lower) && lower.contains("already exists") {
        // `Column 'c' already exists in table 't'` (ALTER TABLE ADD/RENAME
        // COLUMN, src/lib.rs) used to reach the `(table||relation) && already
        // exists` arm below and report 42P07 duplicate_TABLE for a duplicate
        // COLUMN. Must stay ahead of that arm.
        sqlstate::DUPLICATE_COLUMN // 42701
    } else if message_names_a_column(&lower) && (not_found || lower.contains("unknown")) {
        sqlstate::UNDEFINED_COLUMN // 42703
    } else if message_names_an_index(&lower) && lower.contains("already exists") {
        // `ART index 'x' already exists` (`create_art_secondary_index`),
        // `Index 'x' already exists` (the HNSW branch of CREATE INDEX).
        sqlstate::DUPLICATE_OBJECT // 42710
    } else if message_names_an_index(&lower) && not_found {
        // `index "i" does not exist` (`ddl::handle_drop_index`), and
        // `VectorIndexManager`'s `Index 'x' not found`. These two arms sit
        // BEFORE the table/relation rules so an index error can never be
        // reported as 42P01 undefined_table, and AFTER the function/column
        // rules because a message naming both is better classified by the
        // column it names.
        sqlstate::UNDEFINED_OBJECT // 42704
    } else if lower.contains(crate::sql::temp_tables::TEMP_IN_NON_TEMP_SCHEMA) {
        // sprinter 1703dba8e82d: `CREATE TEMPORARY TABLE s.t` — the qualifier
        // and the modifier ask for contradictory things. PostgreSQL's own
        // answer, and the message is PostgreSQL's own wording, anchored on the
        // marker const the single emitter owns so the two cannot drift.
        //
        // Placed AHEAD of the generic table/relation arms below: the message
        // names a "relation" and would otherwise be classified by whichever of
        // them matched first.
        sqlstate::INVALID_TABLE_DEFINITION // 42P16
    } else if lower.contains("is reserved for session-private temporary tables") {
        // sprinter 1703dba8e82d: a plain `CREATE TABLE pg_temp_9.t` reaching
        // into another live backend's private namespace.
        sqlstate::RESERVED_NAME // 42939
    } else if (lower.contains("table") || lower.contains("relation")) && lower.contains("already exists") {
        sqlstate::DUPLICATE_TABLE // 42P07
    } else if (lower.contains("table") || lower.contains("relation")) && not_found {
        sqlstate::UNDEFINED_TABLE // 42P01
    } else {
        sqlstate::INTERNAL_ERROR // XX000
    }
}

/// A recognised `SET ROLE` / `SET SESSION AUTHORIZATION` statement. It is run
/// on the session, never acknowledged with a bare `CommandComplete("SET")`.
pub(super) struct SetRoleTarget;

/// Detail/hint fields for the ErrorResponse, keyed on the mapped SQLSTATE.
///
/// Populated where they help a client act: retry guidance for
/// serialization failures/deadlocks, and the offending name for undefined
/// table/column (extracted from the engine's quoted message).
/// Decision 2(h) on the wire, as PostgreSQL sends it: `M` is exactly `cached plan
/// must not change result type` and what Nano knows goes to `D`. A refusal made
/// before the statement ran also names `RevalidateCachedQuery` in `R` (and its
/// file in `F`), the field asyncpg and pgjdbc key on to prepare again and retry.
/// `L` is not sent: there is no line of Nano's to give, and no driver reads it.
/// The wire writers' last-resort refusal carries no `R`: the statement may have
/// taken effect, and a driver that retried it would apply it twice.
pub(super) fn cached_plan_error_fields(message: &str) -> Option<WireErrorText> {
    let marker = crate::error::ROW_DESCRIPTION_MISMATCH_MARKER;
    let at = message.find(marker)?;
    let detail = message
        .get(at + marker.len()..)
        .unwrap_or_default()
        .trim_start_matches(':')
        .trim()
        .to_string();
    let source = message
        .contains(crate::error::RESULT_TYPE_REFUSED_BEFORE_RUN_MARKER)
        .then_some(("plancache.c", "RevalidateCachedQuery"));
    Some(WireErrorText {
        message: marker.to_string(),
        detail: (!detail.is_empty()).then_some(detail),
        source,
    })
}

/// An ErrorResponse's text fields, where they are not `error.to_string()`.
pub(super) struct WireErrorText {
    pub(super) message: String,
    pub(super) detail: Option<String>,
    pub(super) source: Option<(&'static str, &'static str)>,
}

pub(crate) fn detail_hint_for_error(code: &str, error: &Error) -> (Option<String>, Option<String>) {
    use crate::network::protocol::sqlstate;

    if let Error::Raised { detail, hint, .. } = error {
        return (detail.clone(), hint.clone());
    }
    if let Error::SerializationFailure { .. } = error {
        return (error.serialization_detail(), error.serialization_hint());
    }
    let message = error.to_string();
    match code {
        sqlstate::SERIALIZATION_FAILURE => (
            Some("Another transaction committed a conflicting write first (first-committer-wins).".to_string()),
            Some("Retry the transaction.".to_string()),
        ),
        sqlstate::DEADLOCK_DETECTED => (
            Some("This transaction was chosen as the deadlock victim and rolled back.".to_string()),
            Some("Retry the transaction.".to_string()),
        ),
        sqlstate::UNDEFINED_TABLE => (
            first_quoted_reference(&message).map(|name| format!("Table '{name}' does not exist in the catalog.")),
            Some("Check the table name, or create the table first.".to_string()),
        ),
        sqlstate::UNDEFINED_COLUMN => (
            first_quoted_reference(&message).map(|name| format!("Column '{name}' does not exist.")),
            Some("Check the column name against the table definition.".to_string()),
        ),
        _ => (None, None),
    }
}

#[derive(Default)]
pub(crate) struct StructuredErrorFields {
    pub(crate) position: Option<i32>,
    pub(crate) schema_name: Option<String>,
    pub(crate) table_name: Option<String>,
    pub(crate) column_name: Option<String>,
    pub(crate) constraint_name: Option<String>,
    pub(crate) detail: Option<String>,
}

fn extract_quoted_after_ci(haystack: &str, needle: &str) -> Option<String> {
    let lower = haystack.to_ascii_lowercase();
    let needle_lower = needle.to_ascii_lowercase();
    let idx = lower.find(&needle_lower)?;
    let rest = haystack.get(idx + needle.len()..)?.trim_start();
    let quote = rest.chars().next()?;
    if quote != '\'' && quote != '"' {
        return None;
    }
    let inner = rest.get(quote.len_utf8()..)?;
    let end = inner.find(quote)?;
    inner.get(..end).map(str::to_string)
}

fn extract_dml_target_relation(stmt_sql: Option<&str>) -> Option<String> {
    let sql = pg_skip_leading_comments(stmt_sql?).trim();
    let rest = if starts_with_icase(sql, "INSERT") {
        let after_ins = sql.get(6..)?.trim_start();
        if starts_with_icase(after_ins, "INTO") {
            after_ins.get(4..)?.trim_start()
        } else {
            return None;
        }
    } else if starts_with_icase(sql, "UPDATE") {
        let after_upd = sql.get(6..)?.trim_start();
        if starts_with_icase(after_upd, "ONLY")
            && after_upd.get(4..).is_some_and(|r| r.starts_with(char::is_whitespace))
        {
            after_upd.get(4..)?.trim_start()
        } else {
            after_upd
        }
    } else if starts_with_icase(sql, "DELETE") {
        let after_del = sql.get(6..)?.trim_start();
        if starts_with_icase(after_del, "FROM") {
            let after_from = after_del.get(4..)?.trim_start();
            if starts_with_icase(after_from, "ONLY")
                && after_from.get(4..).is_some_and(|r| r.starts_with(char::is_whitespace))
            {
                after_from.get(4..)?.trim_start()
            } else {
                after_from
            }
        } else {
            return None;
        }
    } else {
        return None;
    };

    let mut out = String::new();
    let mut rem = rest;
    for part_idx in 0..2 {
        rem = rem.trim_start();
        if part_idx > 0 {
            if let Some(after_dot) = rem.strip_prefix('.') {
                out.push('.');
                rem = after_dot.trim_start();
            } else {
                break;
            }
        }
        if let Some(after_q) = rem.strip_prefix('"') {
            let end = after_q.find('"')?;
            out.push_str(after_q.get(..end)?);
            rem = after_q.get(end + 1..)?;
        } else {
            let end = rem
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(rem.len());
            if end == 0 {
                break;
            }
            out.push_str(&rem.get(..end)?.to_ascii_lowercase());
            rem = rem.get(end..)?;
        }
    }
    (!out.is_empty()).then_some(out)
}

fn compute_syntax_error_position(message: &str, stmt_sql: Option<&str>) -> Option<i32> {
    let marker_at = message.find("at Line")?;
    let tail = message.get(marker_at + 7..)?.trim_start_matches([':', ' ']);
    let (line_part, after_comma) = tail.split_once(',')?;
    let line_num: usize = line_part.trim().parse().ok()?;
    let col_tail = after_comma.trim_start();
    let col_str = col_tail
        .strip_prefix("Column")?
        .trim_start_matches([':', ' '])
        .split(|c: char| !c.is_ascii_digit())
        .next()?;
    let col_num: usize = col_str.parse().ok()?;
    if line_num == 0 || col_num == 0 {
        return None;
    }
    if let Some(sql) = stmt_sql {
        let mut cur_line = 1usize;
        for (idx, ch) in sql.chars().enumerate() {
            if cur_line == line_num {
                let char_pos = idx.saturating_add(1);
                return i32::try_from(char_pos.saturating_add(col_num.saturating_sub(1))).ok();
            }
            if ch == '\n' {
                cur_line += 1;
            }
        }
    }
    if line_num == 1 {
        return i32::try_from(col_num).ok();
    }
    None
}

pub(crate) fn extract_structured_error_fields(
    code: &str,
    message: &str,
    stmt_sql: Option<&str>,
    default_schema: &str,
) -> StructuredErrorFields {
    let mut fields = StructuredErrorFields::default();
    if code == "42601" {
        fields.position = compute_syntax_error_position(message, stmt_sql);
        return fields;
    }
    if code == crate::shard::errors::SQLSTATE_WRONG_SHARD {
        fields.table_name = extract_quoted_after_ci(message, "of table");
        return fields;
    }
    if code == crate::shard::errors::SQLSTATE_REFERENCE_WRITE {
        fields.table_name = extract_quoted_after_ci(message, "reference table");
        return fields;
    }
    if !matches!(code, "23502" | "23503" | "23505" | "23514") {
        return fields;
    }

    let raw_rel = extract_quoted_after_ci(message, "of relation")
        .or_else(|| extract_quoted_after_ci(message, "on table"))
        .or_else(|| extract_quoted_after_ci(message, "referenced by"))
        .or_else(|| extract_dml_target_relation(stmt_sql));

    if let Some(rel) = raw_rel {
        match rel.split_once('.') {
            Some((s, t)) => {
                fields.schema_name = Some(s.to_string());
                fields.table_name = Some(t.to_string());
            }
            None => {
                fields.schema_name = Some(default_schema.to_string());
                fields.table_name = Some(rel);
            }
        }
    }

    fields.column_name = extract_quoted_after_ci(message, "null value in column")
        .or_else(|| extract_quoted_after_ci(message, "into column"))
        .or_else(|| {
            if code == "23502" {
                extract_quoted_after_ci(message, "column")
            } else {
                None
            }
        })
        .or_else(|| {
            if code == "23505" {
                let idx = message.find("for columns (")?;
                let inner = message.get(idx + "for columns (".len()..)?;
                let cols = inner.get(..inner.find(')')?)?;
                if !cols.contains(',') {
                    return Some(cols.trim().trim_matches('"').to_string());
                }
                None
            } else {
                None
            }
        });

    fields.constraint_name = extract_quoted_after_ci(message, "constraint")
        .or_else(|| extract_quoted_after_ci(message, "on index"))
        .or_else(|| match code {
            "23505" => fields.table_name.as_ref().map(|t| format!("{t}_pkey")),
            "23503" => fields.table_name.as_ref().map(|t| format!("{t}_fkey")),
            "23514" => fields.table_name.as_ref().map(|t| format!("{t}_check")),
            _ => None,
        });

    fields.detail = match code {
        "23502" => fields
            .column_name
            .as_ref()
            .map(|c| format!("Failing row contains null in column \"{c}\".")),
        "23505" => fields
            .constraint_name
            .as_ref()
            .map(|n| format!("Key already exists (violates unique constraint \"{n}\").")),
        "23503" => fields
            .constraint_name
            .as_ref()
            .map(|n| format!("Referential integrity violated on constraint \"{n}\".")),
        "23514" => fields
            .constraint_name
            .as_ref()
            .map(|n| format!("Failing row violates check constraint \"{n}\".")),
        _ => None,
    };

    fields
}

/// First single-quoted token in an engine error message
/// (`Table 'users' does not exist` → `users`).
fn first_single_quoted(message: &str) -> Option<&str> {
    let start = message.find('\'')? + 1;
    let rest = message.get(start..)?;
    let end = rest.find('\'')?;
    rest.get(..end)
}

/// The quoted relation/column reference an engine error names, in EITHER
/// quoting style, as a dotted string.
///
/// GH#29 moved the resolver's messages to PostgreSQL's spelling, which quotes
/// identifiers with double quotes (`Column "c" does not exist`,
/// `Column "q"."c" does not exist`, `relation "q" does not exist (…)`), while
/// every message that predates it uses single quotes (`Table 'users' does not
/// exist`). `first_single_quoted` saw no `'` in the new shapes and returned
/// `None`, so the wire's DETAIL field for 42703 / 42P01 silently went EMPTY —
/// a user-visible diagnostic regression with no error of its own. Both
/// spellings must produce the same DETAIL.
///
/// A double-quoted reference is joined on `.` so `"q"."c"` reads `q.c` rather
/// than just the qualifier; trailing parenthetical text (the
/// `(missing FROM-clause entry for table "q")` suffix) is not part of the
/// reference and is ignored, because only the run of quoted parts immediately
/// following the first one is consumed.
fn first_quoted_reference(message: &str) -> Option<String> {
    if let Some(single) = first_single_quoted(message) {
        return Some(single.to_string());
    }
    let mut rest = message;
    let mut parts: Vec<&str> = Vec::new();
    while let Some(open) = rest.find('"') {
        // Only keep going while the parts are dot-joined (`"q"."c"`); anything
        // else ends the reference.
        if !parts.is_empty() && rest.get(..open).is_some_and(|gap| gap != ".") {
            break;
        }
        let after = rest.get(open + 1..)?;
        let close = after.find('"')?;
        parts.push(after.get(..close)?);
        rest = after.get(close + 1..)?;
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("."))
    }
}

#[cfg(test)]
mod do_block_split_tests {
    use super::pg_split_exception;

    #[test]
    fn split_handles_newline_before_exception() {
        // KanttBan #14 (v3.30.1 smoke): drizzle-kit emits the
        // EXCEPTION clause on its own line — `\n` before EXCEPTION,
        // which the previous space-bounded needle missed.
        let body = "CREATE TABLE IF NOT EXISTS hdb_test_do (id integer);\n\
                    EXCEPTION WHEN duplicate_object THEN null;";
        let (main, codes) = pg_split_exception(body);
        assert!(main.starts_with("CREATE TABLE"));
        assert!(!main.to_ascii_uppercase().contains("EXCEPTION"));
        assert_eq!(codes, vec!["duplicate_object".to_string()]);
    }

    #[test]
    fn split_still_handles_inline_exception() {
        let body = "ALTER TABLE x ADD COLUMN y INT; EXCEPTION WHEN duplicate_column THEN null;";
        let (main, codes) = pg_split_exception(body);
        assert!(main.starts_with("ALTER TABLE"));
        assert!(!main.to_ascii_uppercase().contains("EXCEPTION"));
        assert_eq!(codes, vec!["duplicate_column".to_string()]);
    }

    #[test]
    fn split_handles_no_exception() {
        let body = "ALTER TABLE x ADD COLUMN y INT;";
        let (main, codes) = pg_split_exception(body);
        assert_eq!(main, body);
        assert!(codes.is_empty());
    }

    #[test]
    fn split_does_not_match_exception_inside_identifier() {
        // `MY_EXCEPTION_TABLE` should not be confused with the EXCEPTION
        // keyword. Standalone EXCEPTION later in the body still wins.
        let body = "SELECT * FROM my_exception_table;\nEXCEPTION WHEN others THEN null;";
        let (main, codes) = pg_split_exception(body);
        assert!(main.starts_with("SELECT"));
        assert!(main.to_ascii_uppercase().contains("MY_EXCEPTION_TABLE"));
        assert!(!main.to_ascii_uppercase().ends_with("EXCEPTION"));
        assert_eq!(codes, vec!["others".to_string()]);
    }
}

#[cfg(test)]
#[allow(clippy::indexing_slicing)]
mod sql_statement_splitter_tests {
    //! HDB-005 FIX 6 — `pg_split_sql_respecting_quotes` scans COMMENTS as
    //! comments.
    //!
    //! This splitter serves both `EmbeddedDatabase::execute_sql_script` and the
    //! PostgreSQL SIMPLE-QUERY protocol, and migration runners (Flyway, dbmate,
    //! sqlx) send a whole `.sql` file as one simple query. With no comment
    //! state, a single unpaired `"` or `'` inside a comment opened an
    //! identifier/literal that swallowed every following `;` — turning a
    //! multi-statement migration into one unparseable blob.
    use super::pg_split_sql_respecting_quotes as split;

    #[test]
    fn an_unpaired_double_quote_in_a_line_comment_does_not_swallow_the_file() {
        let sql = "-- widen to 24\" panel\nALTER TABLE t ALTER COLUMN w TYPE INT;\nSELECT 1;";
        let statements = split(sql);
        assert_eq!(statements.len(), 2, "{statements:?}");
        assert!(statements[0].contains("ALTER TABLE t"), "{statements:?}");
        assert_eq!(statements[1], "SELECT 1");
    }

    #[test]
    fn an_apostrophe_and_a_semicolon_in_a_block_comment_are_inert() {
        let statements = split("/* don't; split */ SELECT 1; SELECT 2;");
        assert_eq!(statements.len(), 2, "{statements:?}");
        assert!(statements[0].ends_with("SELECT 1"), "{statements:?}");
        assert_eq!(statements[1], "SELECT 2");
    }

    #[test]
    fn comment_text_is_copied_through_verbatim() {
        // The comment stays attached to the statement it precedes — the engine
        // strips it with `pg_skip_leading_comments` — so nothing is lost, only
        // re-classified.
        let statements = split("-- header\nSELECT 1;");
        assert_eq!(statements, vec!["-- header\nSELECT 1".to_string()]);
    }

    #[test]
    fn quotes_still_win_over_comment_markers_inside_them() {
        // `--` and `/*` inside a literal or an identifier are DATA, not the
        // start of a comment.
        let statements = split("SELECT '-- not a comment; really'; SELECT 2;");
        assert_eq!(statements.len(), 2, "{statements:?}");
        assert_eq!(statements[0], "SELECT '-- not a comment; really'");

        let statements = split("SELECT \"/* col */\" FROM t; SELECT 2;");
        assert_eq!(statements.len(), 2, "{statements:?}");
        assert!(statements[0].contains("\"/* col */\""), "{statements:?}");
    }

    #[test]
    fn an_unterminated_block_comment_consumes_the_rest() {
        // PostgreSQL treats it the same way. The trailing chunk is comment
        // TEXT, not a statement: `pg_stmt_is_only_comment` (now block-comment
        // aware) drops it, so neither the simple-query batch nor
        // `execute_sql_script` ever sees the `SELECT 2` a comment-blind
        // splitter would have handed them.
        let statements = split("SELECT 1; /* never closed ; SELECT 2;");
        assert_eq!(statements, vec!["SELECT 1".to_string()], "{statements:?}");
        assert!(super::pg_stmt_is_only_comment("/* never closed ; SELECT 2;"));
        assert!(super::pg_stmt_is_only_comment("/* done */"));
        assert!(!super::pg_stmt_is_only_comment("/* done */ SELECT 2"));
    }

    #[test]
    fn dollar_quoted_bodies_and_doubled_apostrophes_still_split_correctly() {
        // Regression guard for the states the comment arms sit next to.
        let statements =
            split("CREATE FUNCTION f() RETURNS int AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql; SELECT 1;");
        assert_eq!(statements.len(), 2, "{statements:?}");
        let statements = split("INSERT INTO t VALUES ('it''s; fine'); SELECT 1;");
        assert_eq!(statements.len(), 2, "{statements:?}");
    }
}

#[cfg(test)]
mod failed_transaction_state_tests {
    use super::*;
    use std::sync::Arc;
    use tokio::io::DuplexStream;

    fn test_handler(db: Arc<EmbeddedDatabase>) -> (PgConnectionHandler<DuplexStream>, DuplexStream) {
        let (stream, client) = tokio::io::duplex(4096);
        let session_id = db
            .create_wire_session("pg_wire_test")
            .expect("wire session creation is infallible");
        let session_handles = db.session_handles(session_id);
        (
            PgConnectionHandler {
                admin: crate::admin::SessionOrigin::tcp(false),
                peer_addr: None,
                database_name: "heliosdb".to_string(),
                stream,
                policy: ConnectionPolicy::embedded_default(&db),
                idle_guc_overridden: false,
                tls_kx_group: None,
                admitted_after_fence: crate::standby_posture::is_fenced(),
                session_ticket: None,
                cancel_requested: None,
                terminating: None,
                session_id,
                database: db.clone(),
                session_handles,
                auth_manager: Arc::new(AuthManager::new(AuthMethod::Trust)),
                catalog: PgCatalog::with_database(db),
                prepared_statements: PreparedStatementManager::new(),
                local_wire_cache: crate::protocol::postgres::result_cache::LocalWireCache::new(),
                authenticated: true,
                transaction_status: TransactionStatus::Idle,
                buffer: BytesMut::with_capacity(8192),
                username: None,
                scram_state: None,
                write_buf: BytesMut::with_capacity(4096),
                suppress_ready_for_query: false,
                statement_error_reported: false,
                last_error_code: String::new(),
                implicit_transaction: false,
                awaiting_sync_after_error: false,
                notify_mailbox: None,
                last_reported_shard_status: None,
            },
            client,
        )
    }

    #[tokio::test]
    async fn applied_publication_error_frames_use_58000_for_simple_and_extended(
    ) -> std::result::Result<(), Box<dyn std::error::Error>> {
        use tokio::io::AsyncReadExt;
        for wait_for_sync in [false, true] {
            let db = Arc::new(EmbeddedDatabase::new_in_memory()?);
            let (mut handler, mut client) = test_handler(db);
            let cause = Error::write_group_too_large(1024, 64);
            let original = cause.to_string();
            let applied = Error::applied_publication_failure(cause);
            handler.send_error_for_query(&applied, wait_for_sync).await?;
            drop(handler);
            let mut wire = Vec::new();
            client.read_to_end(&mut wire).await?;
            assert_eq!(wire.first(), Some(&b'E'));
            let length: [u8; 4] = wire.get(1..5).ok_or("missing ErrorResponse frame length")?.try_into()?;
            let frame_len = usize::try_from(u32::from_be_bytes(length))?;
            let fields = wire
                .get(5..=frame_len)
                .ok_or("truncated ErrorResponse fields")?
                .split(|byte| *byte == 0)
                .collect::<Vec<_>>();
            assert!(
                fields.contains(&b"C58000".as_slice()),
                "wire SQLSTATE must be a system error"
            );
            let message = fields
                .iter()
                .find(|field| field.first() == Some(&b'M'))
                .ok_or("missing ErrorResponse message field")?;
            let message = std::str::from_utf8(message.get(1..).ok_or("truncated message field")?)?;
            assert!(message.contains(crate::error::APPLIED_PUBLICATION_FAILURE_MARKER));
            assert!(message.contains("do not retry these row changes"));
            assert!(
                message.contains(&original),
                "wire retains original derived cap cause: {message}"
            );
            let next_frame = frame_len.checked_add(1).ok_or("ErrorResponse length overflow")?;
            let trailing = wire.get(next_frame..).ok_or("ErrorResponse length exceeds response")?;
            if wait_for_sync {
                assert!(trailing.is_empty(), "extended error awaits Sync");
            } else {
                assert_eq!(trailing, b"Z\0\0\0\x05I", "simple error sends ReadyForQuery");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn query_error_marks_open_transaction_failed_and_reenables_ready() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        db.begin().expect("begin");
        let (mut handler, _client) = test_handler(Arc::clone(&db));
        handler.transaction_status = TransactionStatus::InTransaction;
        handler.suppress_ready_for_query = true;

        handler
            .send_error_for_query(&Error::constraint_violation("duplicate key"), false)
            .await
            .expect("send error");

        assert_eq!(handler.transaction_status, TransactionStatus::Failed);
        assert!(!handler.suppress_ready_for_query);
        assert!(db.in_transaction());
        handler
            .handle_single_query("BEGIN")
            .await
            .expect("BEGIN recovers failed transaction");
        assert_eq!(handler.transaction_status, TransactionStatus::InTransaction);
        db.rollback().expect("rollback cleanup");
    }

    #[tokio::test]
    async fn direct_error_response_marks_open_transaction_failed() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        db.begin().expect("begin");
        let (mut handler, _client) = test_handler(Arc::clone(&db));
        handler.transaction_status = TransactionStatus::InTransaction;

        handler
            .send_error("ERROR", "22023", "bad setting", None, None)
            .await
            .expect("send error");

        assert_eq!(handler.transaction_status, TransactionStatus::Failed);
        assert!(db.in_transaction());
        db.rollback().expect("rollback cleanup");
    }

    #[tokio::test]
    async fn rollback_clears_failed_transaction_state() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        db.execute("BEGIN").expect("begin");
        let (mut handler, _client) = test_handler(db);
        handler.transaction_status = TransactionStatus::Failed;

        handler
            .handle_single_query("ROLLBACK")
            .await
            .expect("rollback after failed transaction");

        assert_eq!(handler.transaction_status, TransactionStatus::Idle);
    }
}

#[cfg(test)]
mod show_branches_wire_tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::AsyncReadExt;
    use tokio::io::DuplexStream;

    fn test_handler(db: Arc<EmbeddedDatabase>) -> (PgConnectionHandler<DuplexStream>, DuplexStream) {
        let (stream, client) = tokio::io::duplex(4096);
        let session_id = db
            .create_wire_session("pg_wire_test")
            .expect("wire session creation is infallible");
        let session_handles = db.session_handles(session_id);
        (
            PgConnectionHandler {
                admin: crate::admin::SessionOrigin::tcp(false),
                peer_addr: None,
                database_name: "heliosdb".to_string(),
                stream,
                policy: ConnectionPolicy::embedded_default(&db),
                idle_guc_overridden: false,
                tls_kx_group: None,
                admitted_after_fence: crate::standby_posture::is_fenced(),
                session_ticket: None,
                cancel_requested: None,
                terminating: None,
                session_id,
                database: db.clone(),
                session_handles,
                auth_manager: Arc::new(AuthManager::new(AuthMethod::Trust)),
                catalog: PgCatalog::with_database(db),
                prepared_statements: PreparedStatementManager::new(),
                local_wire_cache: crate::protocol::postgres::result_cache::LocalWireCache::new(),
                authenticated: true,
                transaction_status: TransactionStatus::Idle,
                buffer: BytesMut::with_capacity(8192),
                username: None,
                scram_state: None,
                write_buf: BytesMut::with_capacity(4096),
                suppress_ready_for_query: false,
                statement_error_reported: false,
                last_error_code: String::new(),
                implicit_transaction: false,
                awaiting_sync_after_error: false,
                notify_mailbox: None,
                last_reported_shard_status: None,
            },
            client,
        )
    }

    fn has_complete_ready_for_query(buf: &[u8]) -> bool {
        let mut pos = 0;
        while pos + 5 <= buf.len() {
            let tag = buf[pos];
            let len = i32::from_be_bytes([buf[pos + 1], buf[pos + 2], buf[pos + 3], buf[pos + 4]]) as usize;
            let end = pos + 1 + len;
            if end > buf.len() {
                return false;
            }
            if tag == b'Z' {
                return true;
            }
            pos = end;
        }
        false
    }

    async fn read_until_ready(mut client: DuplexStream) -> Vec<u8> {
        let mut out = Vec::new();
        let mut chunk = [0_u8; 2048];
        loop {
            let read = tokio::time::timeout(Duration::from_secs(1), client.read(&mut chunk))
                .await
                .expect("timed out waiting for PostgreSQL response")
                .expect("read PostgreSQL response");
            assert!(read > 0, "connection closed before ReadyForQuery; bytes={out:?}");
            out.extend_from_slice(&chunk[..read]);
            if has_complete_ready_for_query(&out) {
                return out;
            }
        }
    }

    fn first_column_text_values(buf: &[u8]) -> Vec<Option<String>> {
        let mut pos = 0;
        let mut values = Vec::new();
        while pos + 5 <= buf.len() {
            let tag = buf[pos];
            let len = i32::from_be_bytes([buf[pos + 1], buf[pos + 2], buf[pos + 3], buf[pos + 4]]) as usize;
            let end = pos + 1 + len;
            if end > buf.len() {
                break;
            }

            if tag == b'D' {
                let mut cur = pos + 5;
                let columns = i16::from_be_bytes([buf[cur], buf[cur + 1]]) as usize;
                cur += 2;
                for idx in 0..columns {
                    let value_len = i32::from_be_bytes([buf[cur], buf[cur + 1], buf[cur + 2], buf[cur + 3]]);
                    cur += 4;
                    if value_len < 0 {
                        if idx == 0 {
                            values.push(None);
                        }
                        continue;
                    }
                    let value_end = cur + value_len as usize;
                    if idx == 0 {
                        values.push(Some(
                            std::str::from_utf8(&buf[cur..value_end])
                                .expect("first column should be UTF-8 text")
                                .to_string(),
                        ));
                    }
                    cur = value_end;
                }
            }

            pos = end;
        }
        values
    }

    #[tokio::test]
    async fn show_branches_simple_query_returns_branch_registry_rows() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        db.execute("CREATE TABLE t(x INT)").expect("create table");
        db.execute("INSERT INTO t VALUES(1),(2),(3)").expect("insert rows");
        db.execute("CREATE BRANCH 'alpha' AS OF NOW").expect("create alpha");
        db.execute("CREATE BRANCH 'beta' AS OF NOW").expect("create beta");

        let (mut handler, client) = test_handler(db);
        handler
            .handle_single_query("SHOW BRANCHES")
            .await
            .expect("SHOW BRANCHES over PostgreSQL wire");

        let response = read_until_ready(client).await;
        let names = first_column_text_values(&response);
        let rendered: Vec<String> = names
            .iter()
            .map(|name| name.clone().unwrap_or_else(|| "<NULL>".to_string()))
            .collect();

        assert!(
            rendered.iter().any(|name| name == "main"),
            "missing main; names={rendered:?}"
        );
        assert!(
            rendered.iter().any(|name| name == "alpha"),
            "missing alpha; names={rendered:?}"
        );
        assert!(
            rendered.iter().any(|name| name == "beta"),
            "missing beta; names={rendered:?}"
        );
        assert!(
            rendered.iter().all(|name| !name.is_empty()),
            "SHOW BRANCHES must not return a blank branch name; names={rendered:?}"
        );
    }
}

#[cfg(test)]
mod sqlstate_mapping_unit_tests {
    //! D4 phase 1: the SQLSTATE mapping, exercised with error values
    //! produced by real SQL against an EmbeddedDatabase wherever the
    //! embedded API can produce the shape (undefined table/column,
    //! duplicate table, unknown function, unique violation,
    //! serialization failure). Deadlock uses the constructor the
    //! LockManager itself uses (a second OS-level session race is not
    //! reproducible deterministically in a unit test).

    use super::{detail_hint_for_error, first_single_quoted, run_guarded, sqlstate_for_error};
    use crate::session::IsolationLevel;
    use crate::{EmbeddedDatabase, Error, Result};

    fn sql_error(db: &EmbeddedDatabase, sql: &str) -> Error {
        db.execute(sql).expect_err("statement must fail")
    }

    /// SELECTs must go through the query path: `execute` does not
    /// evaluate result expressions, which is what surfaces undefined
    /// column errors.
    fn query_error(db: &EmbeddedDatabase, sql: &str) -> Error {
        db.query(sql, &[]).expect_err("query must fail")
    }

    #[test]
    fn undefined_table_maps_to_42p01_with_detail() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let err = query_error(&db, "SELECT * FROM no_such_table");
        let code = sqlstate_for_error(&err);
        assert_eq!(code, "42P01", "got error: {err}");
        let (detail, hint) = detail_hint_for_error(code, &err);
        assert!(
            detail.as_deref().unwrap_or_default().contains("no_such_table"),
            "detail must carry the table name; got {detail:?} for {err}"
        );
        assert!(hint.is_some());
    }

    #[test]
    fn undefined_column_maps_to_42703_with_detail() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE t42703 (id INTEGER PRIMARY KEY)").unwrap();
        // Need a row: projection expressions are evaluated per-row, so an
        // empty table would return Ok([]) instead of the column error.
        db.execute("INSERT INTO t42703 VALUES (1)").unwrap();
        let err = query_error(&db, "SELECT no_such_col FROM t42703");
        let code = sqlstate_for_error(&err);
        assert_eq!(code, "42703", "got error: {err}");
        let (detail, hint) = detail_hint_for_error(code, &err);
        assert!(
            detail.as_deref().unwrap_or_default().contains("no_such_col"),
            "detail must carry the column name; got {detail:?} for {err}"
        );
        assert!(hint.is_some());
    }

    /// GH#29: the resolver now spells identifiers PostgreSQL's way (double
    /// quotes), and the pre-GH#29 engine messages use single quotes. DETAIL is
    /// derived from the message text, so BOTH spellings must fill it — the
    /// double-quoted shapes silently produced an EMPTY DETAIL until
    /// `first_quoted_reference` replaced `first_single_quoted` here.
    #[test]
    fn detail_survives_both_identifier_quoting_styles() {
        use crate::network::protocol::sqlstate;
        let cases: [(&str, &str, &str); 5] = [
            // (sqlstate, engine message, the reference DETAIL must name)
            (sqlstate::UNDEFINED_COLUMN, "Column \"c\" does not exist", "c"),
            (sqlstate::UNDEFINED_COLUMN, "Column \"q\".\"c\" does not exist", "q.c"),
            (sqlstate::UNDEFINED_COLUMN, "Column 'c' does not exist", "c"),
            (sqlstate::UNDEFINED_TABLE, "Table 'users' does not exist", "users"),
            (
                sqlstate::UNDEFINED_TABLE,
                "relation \"q\" does not exist (missing FROM-clause entry for table \"q\")",
                "q",
            ),
        ];
        for (code, message, reference) in cases {
            let err = Error::query_execution(message.to_string());
            let (detail, hint) = detail_hint_for_error(code, &err);
            let detail = detail.unwrap_or_else(|| panic!("DETAIL must not be empty for `{message}`"));
            assert!(
                detail.contains(reference),
                "DETAIL for `{message}` must name `{reference}`; got {detail:?}"
            );
            assert!(hint.is_some(), "HINT must accompany DETAIL for `{message}`");
        }
    }

    #[test]
    fn duplicate_table_maps_to_42p07() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE t42p07 (id INTEGER PRIMARY KEY)").unwrap();
        let err = sql_error(&db, "CREATE TABLE t42p07 (id INTEGER PRIMARY KEY)");
        assert_eq!(sqlstate_for_error(&err), "42P07", "got error: {err}");
    }

    #[test]
    fn undefined_function_maps_to_42883() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE t42883 (id INTEGER PRIMARY KEY)").unwrap();
        db.execute("INSERT INTO t42883 VALUES (1)").unwrap();
        let err = query_error(&db, "SELECT definitely_not_a_function(id) FROM t42883");
        assert_eq!(sqlstate_for_error(&err), "42883", "got error: {err}");
    }

    #[test]
    fn unique_violation_still_maps_to_23505() {
        // Regression guard: the pre-D4 constraint sniffing must not change.
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE t23505 (id INTEGER PRIMARY KEY)").unwrap();
        db.execute("INSERT INTO t23505 VALUES (1)").unwrap();
        let err = sql_error(&db, "INSERT INTO t23505 VALUES (1)");
        assert_eq!(sqlstate_for_error(&err), "23505", "got error: {err}");
    }

    /// An RLS `WITH CHECK` violation is 42501 insufficient_privilege, not a
    /// 235xx integrity code — same as real PostgreSQL. Guards the ordering of
    /// the substring sniffing too: this branch must be tested before the
    /// `"unique"` / `"check"` ones (ROADMAP_V5 §1.1).
    #[test]
    fn rls_policy_violation_maps_to_42501() {
        use crate::tenant::{IsolationMode, RLSCommand, TenantContext};

        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE t42501 (id INTEGER PRIMARY KEY, owner TEXT NOT NULL)")
            .unwrap();
        let tenant = db
            .tenant_manager
            .register_tenant("t42501-tenant".to_string(), IsolationMode::SharedSchema);
        db.tenant_manager.create_rls_policy(
            "t42501".to_string(),
            "owner_only".to_string(),
            "Only alice's rows".to_string(),
            RLSCommand::All,
            "owner = 'alice'".to_string(),
            Some("owner = 'alice'".to_string()),
        );
        db.tenant_manager.set_current_context(TenantContext {
            tenant_id: tenant.id,
            user_id: "alice".to_string(),
            roles: vec![],
            isolation_mode: IsolationMode::SharedSchema,
        });

        let err = sql_error(&db, "INSERT INTO t42501 VALUES (1, 'bob')");
        assert_eq!(sqlstate_for_error(&err), "42501", "got error: {err}");
        db.tenant_manager.clear_current_context();
    }

    #[test]
    fn serialization_failure_maps_to_40001_with_retry_hint() {
        // Real first-committer-wins conflict via two REPEATABLE READ
        // sessions (R0.2).
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE t40001 (id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        db.execute("INSERT INTO t40001 VALUES (1, 100)").unwrap();

        let a = db.create_session("a", IsolationLevel::RepeatableRead).unwrap();
        let b = db.create_session("b", IsolationLevel::RepeatableRead).unwrap();
        db.begin_transaction_for_session(a).unwrap();
        db.begin_transaction_for_session(b).unwrap();
        db.execute_in_session(a, "UPDATE t40001 SET v = 101 WHERE id = 1")
            .unwrap();
        db.commit_transaction_for_session(a).unwrap();
        let err = match db.execute_in_session(b, "UPDATE t40001 SET v = 150 WHERE id = 1") {
            Err(e) => e,
            Ok(_) => db
                .commit_transaction_for_session(b)
                .expect_err("conflicting commit must fail"),
        };

        let code = sqlstate_for_error(&err);
        assert_eq!(code, "40001", "got error: {err}");
        let (detail, hint) = detail_hint_for_error(code, &err);
        assert!(detail.is_some());
        let hint_lc = hint.as_deref().unwrap_or_default().to_ascii_lowercase();
        assert!(
            hint_lc.contains("retry") || hint_lc.contains("retried"),
            "hint must suggest retrying; got {hint:?}"
        );

        let _ = db.rollback_transaction_for_session(b);
        db.destroy_session(a).unwrap();
        db.destroy_session(b).unwrap();
    }

    #[test]
    fn deadlock_maps_to_40p01_with_retry_hint() {
        // Same constructor the LockManager victim path uses
        // (storage/lock_manager.rs: Error::deadlock("Deadlock detected
        // for transaction N")).
        let err = Error::deadlock("Deadlock detected for transaction 7");
        let code = sqlstate_for_error(&err);
        assert_eq!(code, "40P01");
        let (_, hint) = detail_hint_for_error(code, &err);
        assert!(hint
            .as_deref()
            .unwrap_or_default()
            .to_ascii_lowercase()
            .contains("retry"));
    }

    #[test]
    fn write_conflict_maps_to_40001_with_retry_hint() {
        // The typed lock-timeout conflict (storage/lock_manager.rs) is a
        // retriable serialization failure, exactly like first-committer-wins —
        // both surface SQLSTATE 40001 so drivers retry.
        let err = Error::write_conflict("accounts", "42", 7, 9, 1000);
        let code = sqlstate_for_error(&err);
        assert_eq!(code, "40001", "got error: {err}");
        let (detail, hint) = detail_hint_for_error(code, &err);
        assert!(detail.is_some());
        assert!(
            hint.as_deref()
                .unwrap_or_default()
                .to_ascii_lowercase()
                .contains("retry"),
            "hint must suggest retrying; got {hint:?}"
        );
    }

    #[test]
    fn applied_publication_errors_are_system_errors_before_nested_cause_classification() {
        assert_eq!(sqlstate_for_error(&Error::write_group_too_large(1024, 64)), "54000");
        for cause in [
            Error::write_group_too_large(1024, 64),
            Error::transaction("serialization failure: persistent row image changed during graph publication"),
            Error::constraint_violation("duplicate key after derived publication"),
        ] {
            let applied = Error::applied_publication_failure(cause);
            let message = applied.to_string();
            for wrapped in [
                applied,
                Error::transaction(format!("Commit failed: {message}")),
                Error::query_execution(message.clone()),
                Error::Generic(message.clone()),
            ] {
                assert_eq!(sqlstate_for_error(&wrapped), "58000", "{wrapped}");
            }
            assert_eq!(super::sqlstate_for_query_execution_message(&message), "58000");
        }
    }

    #[test]
    fn non_serialization_transaction_error_keeps_25000() {
        let err = Error::transaction("no transaction in progress");
        assert_eq!(sqlstate_for_error(&err), "25000");
    }

    #[test]
    fn unknown_query_execution_error_stays_internal() {
        let err = Error::query_execution("something exotic went wrong");
        assert_eq!(sqlstate_for_error(&err), "XX000");
    }

    #[test]
    fn quoted_name_extraction() {
        assert_eq!(first_single_quoted("Table 'users' does not exist"), Some("users"));
        assert_eq!(first_single_quoted("no quotes here"), None);
        assert_eq!(first_single_quoted("dangling 'quote"), None);
    }

    /// The per-statement panic guard (used on every simple-query and
    /// extended/prepared execution entry) must convert a panic in the
    /// planner/evaluator into a recoverable `XX000` error instead of letting
    /// it unwind the connection task and drop the client (the CONN_LOST
    /// class). This is the mechanism both protocol paths rely on for
    /// isolation.
    #[test]
    fn run_guarded_isolates_panic_into_recoverable_internal_error() {
        let result: Result<i32> = run_guarded(|| panic!("simulated planner/evaluator panic"));
        let err = result.expect_err("a panic must be caught and returned as Err, not unwound");
        assert!(
            err.to_string().contains("internal error while executing statement"),
            "guard must map a caught panic to the canonical statement-failure message; got {err}"
        );
        assert_eq!(
            sqlstate_for_error(&err),
            "XX000",
            "the converted panic must report SQLSTATE XX000 (internal_error); got {err}"
        );
    }

    /// The guard must be transparent for non-panicking calls in both the Ok
    /// and Err directions — no value change, no error-mapping change.
    #[test]
    fn run_guarded_passes_ok_and_err_through_unchanged() {
        let ok: Result<i32> = run_guarded(|| Ok(42));
        assert_eq!(ok.expect("Ok must pass through"), 42);

        let passed: Result<i32> = run_guarded(|| Err(Error::query_execution("no such table 'z' does not exist")));
        let err = passed.expect_err("inner Err must pass through");
        assert_eq!(
            sqlstate_for_error(&err),
            "42P01",
            "a passed-through error must keep its own SQLSTATE mapping; got {err}"
        );
    }

    /// Task #89 — the EXACT emitter strings, verbatim from their raise sites.
    ///
    /// This is the drift tripwire for the anchors: `message_names_a_role` /
    /// `_a_function` / `_a_column` are only correct as long as these are the
    /// shapes the engine writes. An emitter reworded past its anchor degrades
    /// to `XX000 internal_error`, which is WORSE for a driver than the
    /// wrong-but-specific code the anchors replaced — so the strings, not just
    /// the SQL, are what is pinned. (The SQL routes are pinned over the wire in
    /// `wire_tests.rs`; per task #86 these unit tests are the complement, not a
    /// substitute.)
    #[test]
    fn every_audited_emitter_shape_keeps_its_sqlstate() {
        let cases: &[(&str, &str)] = &[
            // --- role: src/sql/executor/mod.rs, all DOUBLE-quoted ---
            ("role \"app\" is reserved and cannot be created", "42501"),
            ("cannot alter built-in role \"postgres\"", "42501"),
            ("cannot drop built-in role \"postgres\"", "42501"),
            ("role \"app\" already exists", "42710"),
            ("role \"ghost\" does not exist", "42704"),
            (
                "role \"app\" cannot be dropped because some objects depend on it (revoke its privileges first)",
                "2BP01",
            ),
            // --- function: quoted and UNQUOTED ---
            ("Function 'f' does not exist", "42883"),
            ("Function 'f' already exists", "42723"),
            ("Unknown scalar function: no_such_fn", "42883"),
            ("Unknown window function: NO_SUCH_WIN", "42883"),
            // Contains the word "table" — the reason the function anchor must
            // NOT copy the index helper's table/relation exclusion.
            ("Unknown table function: no_such_tf", "42883"),
            // --- column ---
            ("Column 'c' not found", "42703"),
            ("Column 'c' not found in table 't'", "42703"),
            ("Column 'c' does not exist in table 't'", "42703"),
            ("ON CONFLICT DO UPDATE: column 'c' not found", "42703"),
            ("Column 'c' already exists in table 't'", "42701"),
            // --- index (v4.21.0 anchors, unchanged) ---
            ("index \"ix\" does not exist", "42704"),
            ("Index 'ix' already exists", "42710"),
            ("ART index 'ix' already exists", "42710"),
            // --- table/relation ---
            ("Table 't' does not exist", "42P01"),
            ("Table 't' already exists", "42P07"),
            ("relation \"t\" does not exist", "42P01"),
            // --- THE HIJACKS: ordinary object names carrying another noun ---
            ("Table 'roles' does not exist", "42P01"),
            ("Table 'user_roles' does not exist", "42P01"),
            ("Table 'roles' already exists", "42P07"),
            ("Table 'functions' does not exist", "42P01"),
            ("Table 'columns' does not exist", "42P01"),
            ("Table 'column' does not exist", "42P01"),
            ("Table 'search_index' does not exist", "42P01"),
            ("Column 'user_role' not found", "42703"),
            ("Column 'role' not found in table 't'", "42703"),
        ];
        for (message, expected) in cases {
            let err = Error::query_execution(*message);
            assert_eq!(
                sqlstate_for_error(&err),
                *expected,
                "`{message}` must map to {expected}"
            );
        }
    }

    /// Task #89 companion, on the `ConstraintViolation` side: the FK message is
    /// the only one here that interpolates USER DATA (the offending parent
    /// values), so the unique arm's old bare `contains("unique")` — checked
    /// FIRST — reported 23505 for a dangling foreign key whose value happened to
    /// be the word `unique`. An ON CONFLICT retry loop keyed on 23505 retries
    /// that forever. Both directions are pinned so the fix is an anchor, not a
    /// reordering that merely moves the bug.
    #[test]
    fn fk_and_unique_violations_are_anchored_not_substring_matched() {
        let cases: &[(&str, &str)] = &[
            (
                "Foreign key constraint 'fk_child_code' violated: row references non-existent parent(code) = (unique)",
                "23503",
            ),
            (
                "Foreign key constraint 'fk_c' violated: referenced row in table 'unique_codes' does not exist",
                "23503",
            ),
            (
                "Deferred foreign key constraint 'fk_c' violated at COMMIT: parent row is missing",
                "23503",
            ),
            (
                "Foreign key constraint 'fk_c' violated: cannot delete row from 'p' - referenced by 'c'",
                "23503",
            ),
            // `ArtIndexError::ForeignKeyViolation` Displays with this wording.
            ("Foreign key violation: parent key not present", "23503"),
            // ... and genuine unique violations, including on names containing
            // "foreign key".
            ("Duplicate key value violates UNIQUE constraint \"u_ix\"", "23505"),
            (
                "Duplicate key value violates PRIMARY KEY constraint \"foreign_key_registry_pkey\"",
                "23505",
            ),
            (
                "UNIQUE constraint 'u' violated: duplicate value for columns (a, b)",
                "23505",
            ),
            ("Duplicate key: 7", "23505"),
            // Untouched neighbours.
            ("new row violates CHECK constraint 'c' on table 't'", "23514"),
            ("new row violates row-level security policy for table \"t\"", "42501"),
        ];
        for (message, expected) in cases {
            let err = Error::constraint_violation(*message);
            assert_eq!(
                sqlstate_for_error(&err),
                *expected,
                "`{message}` must map to {expected}"
            );
        }
    }

    /// GH#27 (residual): the DDL-time foreign-key defaulting and arity
    /// rejections are 42704 undefined_object (key-less parent) and 42830
    /// invalid_foreign_key (arity), produced by real DDL. Before
    /// this both messages fell through to XX000 — and the key-less parent was
    /// not rejected at all (an EMPTY referenced list was persisted).
    #[test]
    fn foreign_key_defaulting_maps_to_42704_and_arity_to_42830() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE fk42830_nopk (id INT)").unwrap();
        db.execute("CREATE TABLE fk42830_pk (id INT PRIMARY KEY)").unwrap();
        db.execute("CREATE TABLE fk42830_child (id INT PRIMARY KEY, p INT, q INT)")
            .unwrap();

        // List-less REFERENCES against a table with no primary key, every
        // spelling and both executor families where the statement reaches both.
        for sql in [
            "CREATE TABLE fk42830_a (id INT PRIMARY KEY, p INT REFERENCES fk42830_nopk)",
            "CREATE TABLE fk42830_b (id INT PRIMARY KEY, p INT, FOREIGN KEY (p) REFERENCES fk42830_nopk)",
            "ALTER TABLE fk42830_child ADD FOREIGN KEY (p) REFERENCES fk42830_nopk",
            "ALTER TABLE fk42830_child ADD COLUMN r INT REFERENCES fk42830_nopk",
        ] {
            let err = sql_error(&db, sql);
            assert_eq!(sqlstate_for_error(&err), "42704", "`{sql}` gave: {err}");
            assert!(
                err.to_string().contains("there is no primary key for referenced table"),
                "`{sql}` must carry PostgreSQL's wording, got: {err}"
            );
        }
        let err = db
            .execute_params(
                "ALTER TABLE fk42830_child ADD FOREIGN KEY (p) REFERENCES fk42830_nopk",
                &[],
            )
            .expect_err("params family must reject too");
        assert_eq!(sqlstate_for_error(&err), "42704", "params family gave: {err}");

        // Arity: two referencing columns against a one-column target.
        for sql in [
            "CREATE TABLE fk42830_c (a INT PRIMARY KEY, b INT, FOREIGN KEY (a, b) REFERENCES fk42830_pk(id))",
            "ALTER TABLE fk42830_child ADD FOREIGN KEY (p, q) REFERENCES fk42830_pk(id)",
            "ALTER TABLE fk42830_child ADD FOREIGN KEY (p, q) REFERENCES fk42830_pk",
        ] {
            let err = sql_error(&db, sql);
            assert_eq!(sqlstate_for_error(&err), "42830", "`{sql}` gave: {err}");
            assert!(
                err.to_string()
                    .contains("number of referencing and referenced columns for foreign key disagree"),
                "`{sql}` must carry PostgreSQL's wording, got: {err}"
            );
        }

        // Nothing above left a relation or a constraint behind.
        assert!(db.query("SELECT * FROM fk42830_a", &[]).is_err());
        assert!(db.query("SELECT * FROM fk42830_b", &[]).is_err());
        assert!(db.query("SELECT * FROM fk42830_c", &[]).is_err());
        // Probe the CATALOG: `SELECT r FROM t` succeeds with zero rows on an
        // empty table (the projection is never evaluated — a separate
        // lenient-resolution defect), so it cannot prove a column is absent.
        let leftover = db
            .query(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'fk42830_child' AND column_name = 'r'",
                &[],
            )
            .unwrap();
        assert!(
            leftover.is_empty(),
            "the rejected ADD COLUMN … REFERENCES must not leave the column behind"
        );
        db.execute("INSERT INTO fk42830_child VALUES (1, 77, 77)")
            .expect("no constraint was recorded by a refused ALTER");
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod md5_auth_wire_tests {
    //! End-to-end MD5 handshake tests driven through the real
    //! `handle_startup` path over an in-memory duplex stream. These verify
    //! the P0 fix: `--auth md5` now performs a genuine
    //! AuthenticationMD5Password challenge/response and fails closed on a
    //! wrong or absent password.
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

    /// Build a handler wired to a caller-supplied `AuthManager`, starting
    /// unauthenticated so the startup auth handshake actually runs.
    fn test_handler_with_auth(
        db: Arc<EmbeddedDatabase>,
        auth: AuthManager,
    ) -> (PgConnectionHandler<DuplexStream>, DuplexStream) {
        let (stream, client) = tokio::io::duplex(4096);
        let session_id = db
            .create_wire_session("pg_wire_test")
            .expect("wire session creation is infallible");
        let session_handles = db.session_handles(session_id);
        (
            PgConnectionHandler {
                admin: crate::admin::SessionOrigin::tcp(false),
                peer_addr: None,
                database_name: "heliosdb".to_string(),
                stream,
                policy: ConnectionPolicy::embedded_default(&db),
                idle_guc_overridden: false,
                tls_kx_group: None,
                admitted_after_fence: crate::standby_posture::is_fenced(),
                session_ticket: None,
                cancel_requested: None,
                terminating: None,
                session_id,
                database: db.clone(),
                session_handles,
                auth_manager: Arc::new(auth),
                catalog: PgCatalog::with_database(db),
                prepared_statements: PreparedStatementManager::new(),
                local_wire_cache: crate::protocol::postgres::result_cache::LocalWireCache::new(),
                authenticated: false,
                transaction_status: TransactionStatus::Idle,
                buffer: BytesMut::with_capacity(8192),
                username: None,
                scram_state: None,
                write_buf: BytesMut::with_capacity(4096),
                suppress_ready_for_query: false,
                statement_error_reported: false,
                last_error_code: String::new(),
                implicit_transaction: false,
                awaiting_sync_after_error: false,
                notify_mailbox: None,
                last_reported_shard_status: None,
            },
            client,
        )
    }

    /// Encode a minimal PostgreSQL v3 StartupMessage with just `user=<user>`.
    fn build_startup(user: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&196_608_i32.to_be_bytes()); // protocol 3.0
        body.extend_from_slice(b"user\0");
        body.extend_from_slice(user.as_bytes());
        body.push(0); // terminate the user value
        body.push(0); // final parameter-list terminator
        let total = (body.len() + 4) as i32;
        let mut msg = total.to_be_bytes().to_vec();
        msg.extend_from_slice(&body);
        msg
    }

    /// Encode a frontend PasswordMessage (`'p'`) carrying `response`.
    fn build_password_message(response: &str) -> Vec<u8> {
        let mut msg = vec![b'p'];
        let len = (4 + response.len() + 1) as i32;
        msg.extend_from_slice(&len.to_be_bytes());
        msg.extend_from_slice(response.as_bytes());
        msg.push(0);
        msg
    }

    /// Compute the libpq MD5 client response for the given credentials + salt.
    fn client_md5_response(password: &str, username: &str, salt: &[u8; 4]) -> String {
        let shadow_body = format!(
            "{:x}",
            md5::compute([password.as_bytes(), username.as_bytes()].concat())
        );
        format!(
            "md5{:x}",
            md5::compute([shadow_body.as_bytes(), salt.as_slice()].concat())
        )
    }

    /// Read the 13-byte AuthenticationMD5Password challenge and return its salt.
    async fn read_md5_challenge(client: &mut DuplexStream) -> [u8; 4] {
        let mut chal = [0u8; 13];
        client.read_exact(&mut chal).await.expect("read md5 challenge");
        assert_eq!(chal[0], b'R', "expected Authentication message type 'R'");
        // int32 length (12) at [1..5], int32 auth type (5 = MD5) at [5..9].
        assert_eq!(i32::from_be_bytes([chal[5], chal[6], chal[7], chal[8]]), 5);
        [chal[9], chal[10], chal[11], chal[12]]
    }

    #[tokio::test]
    async fn md5_handshake_correct_password_authenticates() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        let mut auth = AuthManager::new(AuthMethod::Md5);
        auth.add_user("postgres".to_string(), "s3cret".to_string());
        let (mut handler, mut client) = test_handler_with_auth(Arc::clone(&db), auth);

        let client_task = tokio::spawn(async move {
            client
                .write_all(&build_startup("postgres"))
                .await
                .expect("write startup");
            let salt = read_md5_challenge(&mut client).await;
            let resp = client_md5_response("s3cret", "postgres", &salt);
            client
                .write_all(&build_password_message(&resp))
                .await
                .expect("write password");
            // Return `client` so our end of the pipe stays OPEN (parked in the
            // JoinHandle) until we join below — dropping it here would close the
            // read side and make the server's post-auth writes fail BrokenPipe.
            // We don't drain the trailing AuthOk/ParameterStatus/ReadyForQuery
            // burst (~420 bytes); it fits inside the 4096-byte duplex buffer, so
            // the server's writes complete without a reader.
            client
        });

        tokio::time::timeout(Duration::from_secs(5), handler.handle_startup())
            .await
            .expect("startup did not hang")
            .expect("md5 handshake succeeds");
        assert!(handler.authenticated, "correct password must authenticate");
        let _client = client_task.await.expect("client task");
    }

    #[tokio::test]
    async fn md5_handshake_wrong_password_rejected() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        let mut auth = AuthManager::new(AuthMethod::Md5);
        auth.add_user("postgres".to_string(), "s3cret".to_string());
        let (mut handler, mut client) = test_handler_with_auth(Arc::clone(&db), auth);

        let client_task = tokio::spawn(async move {
            client
                .write_all(&build_startup("postgres"))
                .await
                .expect("write startup");
            let salt = read_md5_challenge(&mut client).await;
            // Response for the WRONG password.
            let resp = client_md5_response("not-the-password", "postgres", &salt);
            client
                .write_all(&build_password_message(&resp))
                .await
                .expect("write password");
            // Keep our end open until join (same rationale as the positive
            // test); the rejection path writes nothing after the challenge, but
            // returning `client` avoids a drop-order footgun if an ErrorResponse
            // write is ever added before the Err return.
            client
        });

        let result = tokio::time::timeout(Duration::from_secs(5), handler.handle_startup())
            .await
            .expect("startup did not hang");
        assert!(result.is_err(), "wrong password must be rejected");
        assert!(!handler.authenticated, "failed auth must leave authenticated=false");
        let _client = client_task.await.expect("client task");
    }

    // =======================================================================
    // SCRAM-SHA-256 over the real handler (GH#20)
    // =======================================================================

    /// Encode a SASLInitialResponse ('p' with mechanism name + length-prefixed body).
    fn build_sasl_initial(mechanism: &str, body: &str) -> Vec<u8> {
        let mut payload = Vec::new();
        payload.extend_from_slice(mechanism.as_bytes());
        payload.push(0);
        payload.extend_from_slice(&(body.len() as i32).to_be_bytes());
        payload.extend_from_slice(body.as_bytes());
        let mut msg = vec![b'p'];
        msg.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        msg.extend_from_slice(&payload);
        msg
    }

    /// Encode a SASLResponse ('p' carrying the raw client-final-message).
    fn build_sasl_response(body: &str) -> Vec<u8> {
        let mut msg = vec![b'p'];
        msg.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        msg.extend_from_slice(body.as_bytes());
        msg
    }

    /// Read one Authentication ('R') message: returns (auth_type, payload).
    async fn read_auth_message(client: &mut DuplexStream) -> (i32, Vec<u8>) {
        let mut head = [0u8; 9];
        client.read_exact(&mut head).await.expect("read auth header");
        assert_eq!(head[0], b'R', "expected Authentication message type 'R'");
        let len = i32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let auth_type = i32::from_be_bytes([head[5], head[6], head[7], head[8]]);
        let remaining = len.saturating_sub(8);
        let mut payload = vec![0u8; remaining];
        if remaining > 0 {
            client.read_exact(&mut payload).await.expect("read auth payload");
        }
        (auth_type, payload)
    }

    /// Drive a full SCRAM exchange as a real client would. Returns whether the
    /// server reached AuthenticationOk (auth type 0) after SASLFinal.
    async fn scram_client_exchange(client: &mut DuplexStream, username: &str, password: &str) -> bool {
        use super::super::auth::{scram_hi, scram_hmac_sha256};

        client.write_all(&build_startup(username)).await.expect("startup");

        // AuthenticationSASL (10): mechanism list.
        let (ty, _mechs) = read_auth_message(client).await;
        assert_eq!(ty, 10, "expected AuthenticationSASL");

        let client_nonce = "rOprNGfwEbeRWgbNEkqO";
        let client_first_bare = format!("n=,r={client_nonce}");
        let client_first = format!("n,,{client_first_bare}");
        client
            .write_all(&build_sasl_initial("SCRAM-SHA-256", &client_first))
            .await
            .expect("sasl initial");

        // AuthenticationSASLContinue (11): server-first-message.
        let (ty, payload) = read_auth_message(client).await;
        assert_eq!(ty, 11, "expected AuthenticationSASLContinue");
        let server_first = String::from_utf8(payload).expect("server-first utf8");

        // Parse r=, s=, i= exactly as libpq does.
        let mut combined_nonce = String::new();
        let mut salt_b64 = String::new();
        let mut iterations: u32 = 0;
        for part in server_first.split(',') {
            if let Some(v) = part.strip_prefix("r=") {
                combined_nonce = v.to_string();
            } else if let Some(v) = part.strip_prefix("s=") {
                salt_b64 = v.to_string();
            } else if let Some(v) = part.strip_prefix("i=") {
                iterations = v.parse().unwrap_or(0);
            }
        }
        let salt = super::super::auth::base64_decode(&salt_b64).expect("decode salt");

        // Derive the proof from the salt/iterations THE SERVER ADVERTISED. If the
        // server invented a random salt (GH#20) this proof cannot match its stored
        // key and the exchange fails for every password.
        let salted = scram_hi(password, &salt, iterations);
        let client_key = scram_hmac_sha256(&salted, b"Client Key");
        let stored_key = {
            use sha2::{Digest, Sha256};
            let mut h = Sha256::new();
            h.update(&client_key);
            h.finalize().to_vec()
        };
        let client_final_without_proof = format!("c=biws,r={combined_nonce}");
        let auth_message = format!("{client_first_bare},{server_first},{client_final_without_proof}");
        let client_signature = scram_hmac_sha256(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(client_signature.iter())
            .map(|(a, b)| a ^ b)
            .collect();
        let proof_b64 = super::super::auth::base64_encode(&proof).expect("encode proof");
        let client_final = format!("{client_final_without_proof},p={proof_b64}");
        client
            .write_all(&build_sasl_response(&client_final))
            .await
            .expect("sasl response");

        // AuthenticationSASLFinal (12) then — REQUIRED — AuthenticationOk (0).
        let (ty, _) = read_auth_message(client).await;
        assert_eq!(ty, 12, "expected AuthenticationSASLFinal");
        let (ty, _) = read_auth_message(client).await;
        ty == 0
    }

    fn scram_auth_manager(username: &str, password: &str) -> AuthManager {
        use super::super::password_store::{InMemoryPasswordStore, SharedPasswordStore};
        // Provision through SharedPasswordStore's inherent `add_user` (the one on
        // InMemoryPasswordStore is a `PasswordStore` trait method). This is the same
        // route `main.rs` uses for `--auth scram-sha-256 --password`, so the credential
        // under test is built exactly as a real deployment builds it — including its
        // own randomly chosen salt, which is the whole point of GH#20.
        let store = SharedPasswordStore::new(InMemoryPasswordStore::new());
        store.add_user(username, password).expect("add user");
        AuthManager::with_password_store(AuthMethod::ScramSha256, store)
    }

    /// GH#20's regression test, at the WIRE level. The module-level round-trip in
    /// `tests/auth_wire_matrix_tests.rs` proves the SCRAM math agrees with a stored
    /// credential; this proves the HANDLER actually feeds it that credential's salt
    /// rather than a per-connection random one. Reverting handler.rs to
    /// `ScramAuthState::new` fails this and only this.
    #[tokio::test]
    async fn scram_handshake_correct_password_authenticates() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        let auth = scram_auth_manager("postgres", "S3cretTestPw_ExampleOnly");
        let (mut handler, mut client) = test_handler_with_auth(Arc::clone(&db), auth);

        let client_task = tokio::spawn(async move {
            let ok = scram_client_exchange(&mut client, "postgres", "S3cretTestPw_ExampleOnly").await;
            (client, ok)
        });

        tokio::time::timeout(Duration::from_secs(5), handler.handle_startup())
            .await
            .expect("startup did not hang")
            .expect("SCRAM handshake with the CORRECT password must succeed");
        assert!(handler.authenticated, "correct password must authenticate under SCRAM");

        let (_client, saw_auth_ok) = client_task.await.expect("client task");
        assert!(
            saw_auth_ok,
            "AuthenticationOk must follow AuthenticationSASLFinal — without it libpq reports \
             \"expected authentication request from server, but received S\" even though the \
             proof verified"
        );
    }

    #[tokio::test]
    async fn scram_handshake_wrong_password_rejected() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        let auth = scram_auth_manager("postgres", "S3cretTestPw_ExampleOnly");
        let (mut handler, mut client) = test_handler_with_auth(Arc::clone(&db), auth);

        let client_task = tokio::spawn(async move {
            client.write_all(&build_startup("postgres")).await.expect("startup");
            let _ = read_auth_message(&mut client).await; // SASL
            let client_first = "n,,n=,r=rOprNGfwEbeRWgbNEkqO";
            client
                .write_all(&build_sasl_initial("SCRAM-SHA-256", client_first))
                .await
                .expect("sasl initial");
            let (_, payload) = read_auth_message(&mut client).await; // SASLContinue
            let server_first = String::from_utf8(payload).expect("utf8");
            let combined = server_first
                .split(',')
                .find_map(|p| p.strip_prefix("r="))
                .unwrap_or_default()
                .to_string();
            // A structurally valid but WRONG proof.
            let client_final = format!("c=biws,r={combined},p={}", "A".repeat(43));
            let _ = client.write_all(&build_sasl_response(&client_final)).await;
            client
        });

        let result = tokio::time::timeout(Duration::from_secs(5), handler.handle_startup())
            .await
            .expect("startup did not hang");
        assert!(result.is_err(), "a wrong SCRAM proof must be rejected");
        assert!(!handler.authenticated, "failed SCRAM must leave authenticated=false");
        let _client = client_task.await.expect("client task");
    }

    // -----------------------------------------------------------------------
    // GH#49: a role made with SQL logs in
    // -----------------------------------------------------------------------
    //
    // Wire authentication knew the accounts given at start and nothing else:
    // `CREATE USER claude WITH LOGIN PASSWORD '…'` succeeded and `claude` was
    // refused with 28P01 under every method. The role's record kept the
    // password as written and nothing read it.

    /// One SCRAM login as `user` against `db`. The start-up store holds only
    /// `postgres`, as a server started with `--password` holds it.
    async fn role_scram_login(db: &Arc<EmbeddedDatabase>, user: &'static str, password: &'static str) -> bool {
        let auth = scram_auth_manager("postgres", "Bootstrap_ExampleOnly");
        let (mut handler, mut client) = test_handler_with_auth(Arc::clone(db), auth);
        let client_task = tokio::spawn(async move { scram_client_exchange(&mut client, user, password).await });
        // The start-up packet names no database, so the server looks for one
        // named after the user and, for a role, refuses the connection after
        // the login (3D000, as PostgreSQL does). What is asked here is whether
        // the login itself was accepted.
        let _ = tokio::time::timeout(Duration::from_secs(5), handler.handle_startup())
            .await
            .expect("startup did not hang");
        let logged_in = handler.authenticated;
        // A refused client is still waiting for its next message.
        drop(handler);
        let _ = tokio::time::timeout(Duration::from_secs(1), client_task).await;
        logged_in
    }

    fn stored_password(db: &EmbeddedDatabase, role: &str) -> Option<String> {
        db.storage
            .catalog()
            .get_role(role)
            .expect("read role")
            .and_then(|record| record.password)
    }

    #[tokio::test]
    async fn a_role_made_with_sql_logs_in_with_its_password_and_no_other() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        db.execute("CREATE USER claude WITH LOGIN PASSWORD 'role-pw-1'")
            .expect("create user");
        assert!(
            role_scram_login(&db, "claude", "role-pw-1").await,
            "the role's own password"
        );
        assert!(!role_scram_login(&db, "claude", "role-pw-2").await, "a wrong password");
        assert!(
            !role_scram_login(&db, "claude", "Bootstrap_ExampleOnly").await,
            "another account's password"
        );
        assert!(
            !role_scram_login(&db, "nobody", "role-pw-1").await,
            "a name with no role"
        );
        // The start-up account is what it was.
        assert!(role_scram_login(&db, "postgres", "Bootstrap_ExampleOnly").await);
        assert!(!role_scram_login(&db, "postgres", "role-pw-1").await);
    }

    #[tokio::test]
    async fn a_role_keeps_a_verifier_never_its_password() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        db.execute("CREATE USER claude WITH LOGIN PASSWORD 'role-pw-1'")
            .expect("create user");
        let stored = stored_password(&db, "claude").expect("a stored credential");
        assert!(stored.starts_with("SCRAM-SHA-256$4096:"), "{stored}");
        assert!(!stored.contains("role-pw-1"));
        // Two roles with one password do not share a verifier (a salt each).
        db.execute("CREATE USER other WITH LOGIN PASSWORD 'role-pw-1'")
            .expect("create user");
        assert_ne!(stored_password(&db, "other"), Some(stored.clone()));

        // ALTER ROLE replaces it, and the old password is gone with it.
        db.execute("ALTER ROLE claude PASSWORD 'role-pw-2'")
            .expect("alter role");
        let replaced = stored_password(&db, "claude").expect("a stored credential");
        assert!(replaced.starts_with("SCRAM-SHA-256$") && replaced != stored);
        assert!(role_scram_login(&db, "claude", "role-pw-2").await);
        assert!(!role_scram_login(&db, "claude", "role-pw-1").await);

        // A verifier given as the password (a dump of roles) is kept as it is.
        db.execute(&format!("CREATE USER restored WITH LOGIN PASSWORD '{replaced}'"))
            .expect("create user from a verifier");
        assert_eq!(stored_password(&db, "restored"), Some(replaced));
        assert!(role_scram_login(&db, "restored", "role-pw-2").await);

        // PASSWORD NULL takes the login away.
        db.execute("ALTER ROLE claude PASSWORD NULL").expect("alter role");
        assert_eq!(stored_password(&db, "claude"), None);
        assert!(!role_scram_login(&db, "claude", "role-pw-2").await);
    }

    #[tokio::test]
    async fn a_role_without_login_or_past_its_time_is_refused() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        // CREATE ROLE does not imply LOGIN.
        db.execute("CREATE ROLE reader PASSWORD 'role-pw-1'")
            .expect("create role");
        assert!(!role_scram_login(&db, "reader", "role-pw-1").await, "NOLOGIN");
        db.execute("ALTER ROLE reader LOGIN").expect("alter role");
        assert!(role_scram_login(&db, "reader", "role-pw-1").await, "LOGIN");

        db.execute("CREATE USER past WITH LOGIN PASSWORD 'role-pw-1' VALID UNTIL '2020-01-01 00:00:00'")
            .expect("create user");
        assert!(!role_scram_login(&db, "past", "role-pw-1").await, "expired");
        db.execute("CREATE USER future WITH LOGIN PASSWORD 'role-pw-1' VALID UNTIL '2999-01-01'")
            .expect("create user");
        assert!(role_scram_login(&db, "future", "role-pw-1").await, "not expired");
        db.execute("CREATE USER forever WITH LOGIN PASSWORD 'role-pw-1' VALID UNTIL 'infinity'")
            .expect("create user");
        assert!(role_scram_login(&db, "forever", "role-pw-1").await, "infinity");
        // A text that is not a time closes the login instead of opening it.
        db.execute("CREATE USER vague WITH LOGIN PASSWORD 'role-pw-1' VALID UNTIL 'next spring'")
            .expect("create user");
        assert!(!role_scram_login(&db, "vague", "role-pw-1").await, "not a time");
    }

    #[tokio::test]
    async fn a_password_stored_by_an_earlier_release_does_not_log_in_until_it_is_set_again() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        db.execute("CREATE USER legacy WITH LOGIN PASSWORD 'placeholder'")
            .expect("create user");
        // The record as a release before 4.42.0 wrote it: the password as text.
        let catalog = db.storage.catalog();
        let mut record = catalog.get_role("legacy").expect("read role").expect("role");
        record.password = Some("old-plain-pw".to_string());
        catalog.save_role(&record).expect("save role");

        assert!(!role_scram_login(&db, "legacy", "old-plain-pw").await);
        db.execute("ALTER ROLE legacy PASSWORD 'old-plain-pw'")
            .expect("alter role");
        assert!(role_scram_login(&db, "legacy", "old-plain-pw").await);
    }

    #[tokio::test]
    async fn a_role_logs_in_after_the_store_is_reopened() {
        let dir = tempfile::tempdir().expect("dir");
        {
            let db = Arc::new(EmbeddedDatabase::new(dir.path()).expect("db"));
            db.execute("CREATE USER claude WITH LOGIN PASSWORD 'role-pw-1'")
                .expect("create user");
            assert!(role_scram_login(&db, "claude", "role-pw-1").await);
        }
        let db = Arc::new(EmbeddedDatabase::new(dir.path()).expect("db"));
        assert!(role_scram_login(&db, "claude", "role-pw-1").await);
        assert!(!role_scram_login(&db, "claude", "role-pw-2").await);
    }

    #[tokio::test]
    async fn a_role_logs_in_under_password_authentication_too() {
        use super::super::password_store::{InMemoryPasswordStore, SharedPasswordStore};
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        db.execute("CREATE USER claude WITH LOGIN PASSWORD 'role-pw-1'")
            .expect("create user");
        for (user, password, expected) in [
            ("claude", "role-pw-1", true),
            ("claude", "role-pw-2", false),
            ("nobody", "role-pw-1", false),
            ("postgres", "Bootstrap_ExampleOnly", true),
        ] {
            let store = SharedPasswordStore::new(InMemoryPasswordStore::new());
            store.add_user("postgres", "Bootstrap_ExampleOnly").expect("add user");
            let auth = AuthManager::with_password_store(AuthMethod::CleartextPassword, store);
            let (mut handler, mut client) = test_handler_with_auth(Arc::clone(&db), auth);
            let client_task = tokio::spawn(async move {
                client.write_all(&build_startup(user)).await.expect("startup");
                let _ = read_auth_message(&mut client).await; // AuthenticationCleartextPassword
                let _ = client.write_all(&build_password_message(password)).await;
                client
            });
            let _ = tokio::time::timeout(Duration::from_secs(5), handler.handle_startup())
                .await
                .expect("startup did not hang");
            assert_eq!(handler.authenticated, expected, "{user} / {password}");
            let _ = tokio::time::timeout(Duration::from_secs(1), client_task).await;
        }
    }
}

/// Bounded SQL-shape admission for a history-guarded CLI standby. This is not
/// function volatility analysis: SELECT UDF side effects need a separate
/// storage/session policy. The one exception is the sequence pair: `nextval` /
/// `setval` persist a high-water mark, so a read that calls either is denied here
/// (SQLSTATE 25006 before the engine is reached); the storage write gate refuses
/// the write as the backstop. Unknown utility statements are denied, not guessed.
///
/// Spec P1.4: also the admission rule of an `EmbeddedDatabase` serving a
/// physical standby (`EmbeddedDatabase::admit_on_physical_standby`), so the
/// wire and the embedded API cannot disagree about what a standby serves. A
/// function of the text alone: the same text is always admitted or refused.
#[cfg(any(feature = "ha-tier1", test))]
pub(crate) fn guarded_standby_statement_allowed(sql: &str) -> bool {
    use sqlparser::ast::{Expr, Query, SetExpr, Statement, Visitor};
    use std::ops::ControlFlow;

    // A standby keeps its own heliosdb.auto.conf: ALTER SYSTEM and RELOAD
    // CONFIG change no replicated data.
    if crate::runtime_config::statement::parse(sql).is_some() {
        return true;
    }
    #[cfg(feature = "ha-tier1")]
    if crate::replication::online_ops::statement::parse(sql).is_some() {
        return true;
    }

    struct ReadQuery;
    impl Visitor for ReadQuery {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
            if let Expr::Function(function) = expr {
                // `pg_catalog.nextval` too: the last name part decides.
                let name = function
                    .name
                    .0
                    .last()
                    .map(|part| part.value.as_str())
                    .unwrap_or_default();
                if name.eq_ignore_ascii_case("nextval") || name.eq_ignore_ascii_case("setval") {
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<Self::Break> {
            // The visitor reaches write statements inside CTEs/subqueries too.
            if matches!(statement, Statement::Query(_)) {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        }
        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
            fn has_into(body: &SetExpr) -> bool {
                let mut stack = vec![body];
                while let Some(cur) = stack.pop() {
                    match cur {
                        SetExpr::Select(select) => {
                            if select.into.is_some() {
                                return true;
                            }
                        }
                        SetExpr::SetOperation { left, right, .. } => {
                            stack.push(right);
                            stack.push(left);
                        }
                        // Nested Query/CTE/subquery nodes are visited independently.
                        _ => {}
                    }
                }
                false
            }
            if !query.locks.is_empty() || has_into(&query.body) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
    }
    let statements = pg_split_sql_respecting_quotes(sql);
    if statements.len() > 1 {
        return false;
    }
    let sql = pg_skip_leading_comments(sql).trim();
    if sql.trim_end_matches(';').trim().is_empty() {
        return true;
    }
    if classify_transaction_control(sql).is_some() {
        return true;
    }
    if let Some(copy) = super::copy::parse_copy(sql) {
        return copy.to_stdout;
    }
    // sprinter 6bc4a4040eb7 (B4 fix pass): binds this session, like `SET
    // heliosdb.branch` and the startup packet's `db@branch`. Nothing is written.
    if is_use_branch_statement(sql) {
        return true;
    }
    // These RESET forms have explicit session-only interceptors. The SQL parser
    // does not support every RESET spelling accepted by the wire layer.
    if starts_with_icase(sql, "RESET ")
        && (EmbeddedDatabase::is_session_guc_statement(sql)
            || EmbeddedDatabase::is_search_path_statement(sql)
            || EmbeddedDatabase::is_application_name_statement(sql)
            || EmbeddedDatabase::is_timeout_guc_statement(sql))
    {
        return true;
    }
    let rewritten = pg_rewrite_empty_projection(sql);
    let Ok(mut statements) = crate::sql::Parser::new().parse(&rewritten) else {
        return false;
    };
    if statements.len() != 1 {
        for stmt in statements {
            crate::sql::ast_safety::drop_statement_iterative(stmt);
        }
        return false;
    }
    let statement = crate::sql::ast_safety::SafeStatement::new(statements.remove(0));
    match &*statement {
        Statement::Query(_) => {
            crate::sql::ast_safety::visit_statement_iterative(&statement, &mut ReadQuery).is_continue()
        }
        // EXPLAIN of an admitted query is allowed; all utility/DML plans are
        // conservatively denied even without ANALYZE. ANALYZE cannot hide writes.
        Statement::Explain { statement, .. } => {
            matches!(statement.as_ref(), Statement::Query(_))
                && crate::sql::ast_safety::visit_statement_iterative(statement, &mut ReadQuery).is_continue()
        }
        Statement::SetVariable { .. }
        | Statement::SetTimeZone { .. }
        | Statement::SetRole { .. }
        | Statement::SetTransaction { .. }
        | Statement::ShowVariable { .. }
        | Statement::ShowVariables { .. }
        | Statement::Savepoint { .. }
        | Statement::ReleaseSavepoint { .. }
        | Statement::Deallocate { .. } => true,
        // Includes SQL EXECUTE/PREPARE, DO/CALL, DDL, COPY FROM, maintenance,
        // GRANT/REVOKE, branch/HA utilities and unsupported/custom statements.
        _ => false,
    }
}

/// `USE [DATABASE] BRANCH x`, which the SQL parser does not know.
#[cfg(any(feature = "ha-tier1", test))]
fn is_use_branch_statement(sql: &str) -> bool {
    starts_with_icase(sql, "USE ") && crate::sql::Parser::is_use_branch(sql)
}

/// Spec P1.3: whether `sql` — a statement [`guarded_standby_statement_allowed`]
/// admits — reads user data, which a standby that is not ready refuses with
/// SQLSTATE 55000.
///
/// What stays answered in every posture: transaction control, `SET` / `SHOW`
/// / `RESET` and the other session statements, and any query whose every
/// relation is a system view or catalog relation (`pg_catalog.*`,
/// `information_schema.*`, the registered system views — among them
/// `heliosdb_standby_status` and `pg_control_checkpoint()`), including the
/// relation-free probes `SELECT 1`, `SELECT heliosdb_require_ready()`,
/// `SELECT pg_is_in_recovery()` and the LSN functions. Everything else counts
/// as a data read, failing closed: a user table, a view, a CTE name, a
/// table function, `COPY … TO STDOUT`, a statement that does not parse, and a
/// call of a user-defined function (`is_user_function`), whose body reads
/// whatever it likes.
#[cfg(any(feature = "ha-tier1", test))]
pub(crate) fn standby_statement_reads_data(sql: &str, is_user_function: impl Fn(&str) -> bool) -> bool {
    use sqlparser::ast::{Expr, ObjectName, Statement, Visitor};
    use std::ops::ControlFlow;

    /// Catalog relations the wire layer emulates beside the registry's.
    const WIRE_CATALOG: &[&str] = &[
        "pg_type",
        "pg_class",
        "pg_namespace",
        "pg_attribute",
        "pg_database",
        "pg_index",
        "pg_indexes",
        "pg_sequences",
        "pg_tables",
        "pg_views",
        "pg_constraint",
        "pg_description",
        "pg_roles",
        "pg_user",
        "pg_proc",
        "pg_settings",
        "pg_policies",
        "pg_matviews",
    ];

    fn is_status_relation(name: &ObjectName) -> bool {
        let parts: Vec<String> = name.0.iter().map(|part| part.value.to_lowercase()).collect();
        match parts.as_slice() {
            [schema, _] if schema == "pg_catalog" || schema == "information_schema" => true,
            [bare] => crate::sql::dict::is_dictionary_name(bare) || WIRE_CATALOG.contains(&bare.as_str()),
            _ => false,
        }
    }

    struct DataReads<F> {
        is_user_function: F,
    }
    impl<F: Fn(&str) -> bool> Visitor for DataReads<F> {
        type Break = ();
        fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<Self::Break> {
            if is_status_relation(relation) {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        }
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
            if let Expr::Function(function) = expr {
                let name = function
                    .name
                    .0
                    .last()
                    .map(|part| part.value.as_str())
                    .unwrap_or_default();
                if (self.is_user_function)(name) {
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        }
    }

    let sql = pg_skip_leading_comments(sql).trim();
    if sql.trim_end_matches(';').trim().is_empty() || classify_transaction_control(sql).is_some() {
        return false;
    }
    if super::copy::parse_copy(sql).is_some() {
        return true;
    }
    if starts_with_icase(sql, "RESET ") || is_use_branch_statement(sql) {
        // The admitted RESET forms are session-only (see the admission rule), and so
        // is binding a branch, as `SET heliosdb.branch` is.
        return false;
    }
    if crate::runtime_config::statement::parse(sql).is_some() {
        return false;
    }
    #[cfg(feature = "ha-tier1")]
    if crate::replication::online_ops::statement::parse(sql).is_some() {
        return false;
    }
    let rewritten = pg_rewrite_empty_projection(sql);
    let Ok(statements) = crate::sql::Parser::new().parse(&rewritten) else {
        return true;
    };
    let statements: Vec<crate::sql::ast_safety::SafeStatement> = statements
        .into_iter()
        .map(crate::sql::ast_safety::SafeStatement::new)
        .collect();
    let mut visitor = DataReads { is_user_function };
    statements.iter().any(|statement| match &**statement {
        Statement::SetVariable { .. }
        | Statement::SetTimeZone { .. }
        | Statement::SetRole { .. }
        | Statement::SetTransaction { .. }
        | Statement::ShowVariable { .. }
        | Statement::ShowVariables { .. }
        | Statement::Savepoint { .. }
        | Statement::ReleaseSavepoint { .. }
        | Statement::Deallocate { .. } => false,
        _ => crate::sql::ast_safety::visit_statement_iterative(statement, &mut visitor).is_break(),
    })
}

/// Spec P5.2 §2: what a refused `pg_promote` answers (`answer_pg_promote`).
#[derive(Debug)]
pub(super) struct PgPromoteRefusal {
    code: &'static str,
    message: String,
    hint: Option<String>,
}

/// The forms `pg_promote` is answered in (spec P5.2 §2), as its hint says.
pub(crate) const PG_PROMOTE_USAGE: &str = "SELECT pg_promote(wait boolean DEFAULT true, wait_seconds integer \
     DEFAULT 60), alone and with literal arguments: SELECT pg_promote(true, 60), pg_promote(false, 60), \
     pg_promote(true) or pg_promote()";

/// Spec R3b: the forms of `SWITCHOVER` this session answers.
pub(crate) const SWITCHOVER_USAGE: &str = "SWITCHOVER TO '<standby node id, replication address or alias>' or \
     SWITCHOVER CHECK TO '<standby>' (CHECK lists the preflight's checks and changes nothing)";

/// Spec R3b (Sprinter bbba90ddfc61): a `SWITCHOVER` statement this session
/// answers itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SwitchoverStatement {
    /// `SWITCHOVER TO '<target>'`.
    To(String),
    /// `SWITCHOVER CHECK [TO] '<target>'`.
    Check(String),
}

/// Spec R3b: whether `sql` is a `SWITCHOVER` (or `HA SWITCHOVER`) statement
/// — `Some(Err(usage))` for one this session cannot read.
pub(crate) fn parse_switchover_statement(sql: &str) -> Option<std::result::Result<SwitchoverStatement, String>> {
    /// `text` past a leading `keyword` (any case) and the whitespace after it.
    fn keyword<'a>(text: &'a str, word: &str) -> Option<&'a str> {
        let head = text.get(..word.len())?;
        let tail = text.get(word.len()..)?;
        (head.eq_ignore_ascii_case(word) && tail.starts_with(char::is_whitespace)).then(|| tail.trim_start())
    }
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    let statement = keyword(trimmed, "HA").unwrap_or(trimmed);
    let rest = match keyword(statement, "SWITCHOVER") {
        Some(rest) => rest,
        // `SWITCHOVER` alone, or followed by something but whitespace.
        None if statement.eq_ignore_ascii_case("SWITCHOVER") => {
            return Some(Err(format!("SWITCHOVER needs TO and a standby: {SWITCHOVER_USAGE}")))
        }
        None => return None,
    };
    let (check, rest) = match keyword(rest, "CHECK") {
        Some(rest) => (true, rest),
        None => (false, rest),
    };
    let rest = match keyword(rest, "TO") {
        Some(rest) => rest,
        None if check => rest,
        None => return Some(Err(format!("SWITCHOVER needs TO and a standby: {SWITCHOVER_USAGE}"))),
    };
    let quoted = ['\'', '"']
        .into_iter()
        .find_map(|quote| rest.strip_prefix(quote).map(|inner| (quote, inner)));
    let target = match quoted {
        Some((quote, inner)) => match inner.split_once(quote) {
            Some((name, after)) if after.trim().is_empty() => name.to_string(),
            _ => {
                return Some(Err(format!(
                    "the standby's name is not one quoted string: {SWITCHOVER_USAGE}"
                )))
            }
        },
        None if !rest.is_empty() && !rest.contains(char::is_whitespace) => rest.to_string(),
        None => return Some(Err(format!("SWITCHOVER needs a standby: {SWITCHOVER_USAGE}"))),
    };
    if target.trim().is_empty() {
        return Some(Err(format!("SWITCHOVER needs a standby: {SWITCHOVER_USAGE}")));
    }
    Some(Ok(if check {
        SwitchoverStatement::Check(target)
    } else {
        SwitchoverStatement::To(target)
    }))
}

#[cfg(test)]
mod switchover_statement_tests {
    use super::{parse_switchover_statement as parse, SwitchoverStatement};

    /// Spec R3b: the forms the session answers, and what it refuses.
    #[test]
    fn switchover_statements_are_read_by_the_session() {
        let to = |target: &str| Some(Ok(SwitchoverStatement::To(target.to_string())));
        let check = |target: &str| Some(Ok(SwitchoverStatement::Check(target.to_string())));
        assert_eq!(parse("SWITCHOVER TO 'node-1'"), to("node-1"));
        assert_eq!(parse("  switchover to \"127.0.0.1:41000\" ; "), to("127.0.0.1:41000"));
        assert_eq!(parse("HA SWITCHOVER TO standby_b"), to("standby_b"));
        assert_eq!(parse("SWITCHOVER CHECK TO 'node-1'"), check("node-1"));
        assert_eq!(parse("SWITCHOVER CHECK 'node-1'"), check("node-1"));
        assert_eq!(parse("switchover check to node_2;"), check("node_2"));
        assert!(matches!(parse("SWITCHOVER 'node-1'"), Some(Err(_))));
        assert!(matches!(parse("SWITCHOVER TO"), Some(Err(_))));
        assert!(matches!(parse("SWITCHOVER TO 'a' 'b'"), Some(Err(_))));
        assert!(matches!(parse("SWITCHOVER TO a b"), Some(Err(_))));
        assert_eq!(parse("SELECT 1"), None);
        assert_eq!(parse("SWITCHOVERS"), None);
        assert_eq!(parse("SELECT 'SWITCHOVER TO x'"), None);
    }
}

/// Spec P5.2 §2: a `SELECT pg_promote(wait, wait_seconds)` the server session
/// answers ([`parse_pg_promote`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PgPromoteCall {
    pub(crate) wait: bool,
    /// As written; its range (1..=3600) is checked by the answer.
    pub(crate) wait_seconds: i64,
    /// The answer's column: `pg_promote`, or the alias it was given.
    pub(crate) column: String,
}

/// Spec P5.2 §2: whether `sql` is a call of `pg_promote` the server session
/// answers itself — a `SELECT` of nothing but `[pg_catalog.]pg_promote(…)`
/// (optionally aliased), the forms HeliosDB Proxy sends
/// (`SELECT pg_promote(true, N)`). `Some(Err(usage))` for such a call whose
/// arguments are not one or two literals of the right types; `None` for
/// anything else, which the evaluator refuses (55000) if it calls the
/// function at all. Text that does not mention the name is never parsed.
pub(crate) fn parse_pg_promote(sql: &str) -> Option<std::result::Result<PgPromoteCall, String>> {
    use sqlparser::ast::{
        Expr, FunctionArg, FunctionArgExpr, FunctionArguments, SelectItem, SetExpr, Statement, UnaryOperator,
        Value as SqlValue,
    };

    fn literal_bool(expr: &Expr) -> Option<bool> {
        match expr {
            Expr::Value(SqlValue::Boolean(value)) => Some(*value),
            Expr::Value(SqlValue::SingleQuotedString(text)) => crate::bool_text::read(text),
            Expr::Nested(inner) => literal_bool(inner),
            _ => None,
        }
    }
    fn literal_integer(expr: &Expr) -> Option<i64> {
        match expr {
            Expr::Value(SqlValue::Number(number, _)) => number.to_string().parse().ok(),
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => literal_integer(expr).and_then(i64::checked_neg),
            Expr::Nested(inner) => literal_integer(inner),
            _ => None,
        }
    }

    const NAME: &[u8] = b"pg_promote";
    // Every form is far shorter; a longer text is never scanned on the hot
    // path (and, should it call the function, the evaluator refuses it).
    const LONGEST: usize = 1024;
    if sql.len() > LONGEST
        || !sql
            .as_bytes()
            .windows(NAME.len())
            .any(|window| window.eq_ignore_ascii_case(NAME))
    {
        return None;
    }
    let statements = crate::sql::Parser::new().parse(pg_skip_leading_comments(sql)).ok()?;
    let [Statement::Query(query)] = statements.as_slice() else {
        return None;
    };
    if query.with.is_some()
        || query.order_by.is_some()
        || query.limit.is_some()
        || query.offset.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
    {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if !select.from.is_empty()
        || select.selection.is_some()
        || select.having.is_some()
        || select.distinct.is_some()
        || select.into.is_some()
        || select.projection.len() != 1
    {
        return None;
    }
    let (expr, alias) = match select.projection.first()? {
        SelectItem::UnnamedExpr(expr) => (expr, None),
        SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
        _ => return None,
    };
    let Expr::Function(function) = expr else {
        return None;
    };
    let named = match function.name.0.as_slice() {
        [name] => name.value.eq_ignore_ascii_case("pg_promote"),
        [schema, name] => {
            schema.value.eq_ignore_ascii_case("pg_catalog") && name.value.eq_ignore_ascii_case("pg_promote")
        }
        _ => false,
    };
    if !named || function.over.is_some() || function.filter.is_some() {
        return None;
    }
    let usage = || {
        Some(Err(format!(
            "pg_promote is answered with literal arguments only: {PG_PROMOTE_USAGE}"
        )))
    };
    let args: Vec<&Expr> = match &function.args {
        FunctionArguments::None => Vec::new(),
        FunctionArguments::Subquery(_) => return usage(),
        FunctionArguments::List(list) => {
            if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
                return usage();
            }
            let mut args = Vec::with_capacity(list.args.len());
            for arg in &list.args {
                match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => args.push(expr),
                    _ => return usage(),
                }
            }
            args
        }
    };
    let (wait, wait_seconds) = match args.as_slice() {
        [] => (Some(true), Some(60)),
        [wait] => (literal_bool(wait), Some(60)),
        [wait, seconds] => (literal_bool(wait), literal_integer(seconds)),
        _ => (None, None),
    };
    let (Some(wait), Some(wait_seconds)) = (wait, wait_seconds) else {
        return usage();
    };
    Some(Ok(PgPromoteCall {
        wait,
        wait_seconds,
        column: alias.unwrap_or_else(|| "pg_promote".to_string()),
    }))
}

#[cfg(test)]
mod pg_promote_tests {
    use super::{parse_pg_promote as parse, PgPromoteCall};

    fn call(wait: bool, wait_seconds: i64) -> PgPromoteCall {
        PgPromoteCall {
            wait,
            wait_seconds,
            column: "pg_promote".to_string(),
        }
    }

    /// Spec P5.2 §2: the forms Proxy (and an operator) sends.
    #[test]
    fn the_accepted_forms_are_recognised() {
        for (sql, want) in [
            ("SELECT pg_promote(true, 5)", call(true, 5)),
            ("select PG_PROMOTE(TRUE, 60);", call(true, 60)),
            ("SELECT pg_promote(false, 60)", call(false, 60)),
            ("SELECT pg_promote(true)", call(true, 60)),
            ("SELECT pg_promote()", call(true, 60)),
            ("SELECT pg_catalog.pg_promote(true, 30)", call(true, 30)),
            ("/* proxy */ SELECT pg_promote(true, 5)", call(true, 5)),
            ("SELECT pg_promote(true, 0)", call(true, 0)),
            ("SELECT pg_promote('t', 10)", call(true, 10)),
        ] {
            assert_eq!(parse(sql), Some(Ok(want)), "{sql}");
        }
        assert_eq!(
            parse("SELECT pg_promote(true, 5) AS promoted"),
            Some(Ok(PgPromoteCall {
                column: "promoted".to_string(),
                ..call(true, 5)
            }))
        );
    }

    #[test]
    fn a_call_with_other_arguments_is_refused_with_the_usage() {
        for sql in [
            "SELECT pg_promote($1, $2)",
            "SELECT pg_promote(true, 'soon')",
            "SELECT pg_promote(1 = 1, 5)",
            "SELECT pg_promote(true, 5, 6)",
        ] {
            let parsed = parse(sql);
            assert!(
                matches!(&parsed, Some(Err(usage)) if usage.contains("literal arguments")),
                "{sql}: {parsed:?}"
            );
        }
    }

    /// Anything else reaches the evaluator, which refuses the function.
    #[test]
    fn other_statements_are_not_taken() {
        for sql in [
            "SELECT 1",
            "SELECT pg_is_in_recovery()",
            "SELECT pg_promote(true, 5)::text",
            "SELECT pg_promote(true, 5), 1",
            "SELECT pg_promote(true, 5) FROM t",
            "SELECT * FROM t WHERE pg_promote()",
            "SELECT 'pg_promote(true, 5)'",
            "SELECT other.pg_promote(true, 5)",
            "INSERT INTO pg_promote VALUES (1)",
        ] {
            assert_eq!(parse(sql), None, "{sql}");
        }
    }
}

#[cfg(test)]
mod guarded_standby_admission_tests {
    use super::guarded_standby_statement_allowed as allowed;

    #[test]
    fn admits_read_shapes_and_session_recovery() {
        for sql in [
            "SELECT 1",
            "/* leading */ SELECT id FROM t WHERE id = $1",
            "WITH c AS (SELECT 1) SELECT * FROM c",
            "VALUES (1), (2)",
            "SELECT (SELECT count(*) FROM t)",
            "SELECT 'INSERT; DELETE'",
            "EXPLAIN SELECT * FROM t",
            "EXPLAIN ANALYZE SELECT * FROM t",
            "COPY t TO STDOUT",
            "BEGIN",
            "COMMIT WORK",
            "ROLLBACK",
            "ROLLBACK TO SAVEPOINT s",
            "SAVEPOINT s",
            "RELEASE SAVEPOINT s",
            "SET application_name = 'replica reader'",
            "SHOW application_name",
            "RESET application_name",
            "SELECT currval('s')",
            "USE BRANCH dev",
            "use database branch dev;",
            "",
            "-- only a comment",
        ] {
            assert!(allowed(sql), "read/session statement denied: {sql}");
        }
    }

    /// sprinter 6bc4a4040eb7 (B4 fix pass): every other branch statement writes.
    #[test]
    fn denies_the_branch_statements_that_write() {
        for sql in [
            "CREATE BRANCH dev AS OF NOW",
            "DROP BRANCH dev",
            "MERGE BRANCH dev INTO main",
            "MERGE BRANCH dev ABORT",
            "USE dev",
            "USE BRANCH dev; INSERT INTO t VALUES (1)",
            "/* leading */ USE BRANCH dev; DROP TABLE t",
        ] {
            assert!(!allowed(sql), "a write admitted: {sql}");
        }
    }

    /// sprinter 6bc4a4040eb7 (B4 fix pass): both wires' codes for the refusals of the
    /// fork point.
    #[test]
    fn the_refusals_of_the_fork_point_have_their_sqlstates() {
        use super::sqlstate_for_error as code;
        use crate::Error;
        assert_eq!(code(&Error::table_name_holds_colon("a:b")), "42602");
        assert_eq!(code(&Error::branch_has_child("p", "c", 1, true)), "2BP01");
        assert_eq!(code(&Error::schema_name_holds_colon("s:1")), "42602");
        assert_eq!(
            code(&Error::branch_anchor_before_shape_change(
                "x",
                "table \"t\" was renamed"
            )),
            "0A000"
        );
        assert_eq!(code(&Error::sql_parse("trailing words")), "42601");
        assert_eq!(
            code(&Error::branch_statement_unsupported("SELECT … AS OF", "x")),
            "0A000"
        );
        assert_eq!(code(&Error::branch_schema_waited_for_fork("t")), "55006");
    }

    #[test]
    fn denies_write_shapes_before_any_fast_path() {
        for sql in [
            "INSERT INTO t VALUES (1)",
            "/* leading */ INSERT INTO t VALUES ($1)",
            "UPDATE t SET id = 2",
            "DELETE FROM t",
            "TRUNCATE t",
            "CREATE TABLE t (id INT)",
            "ALTER TABLE t ADD COLUMN x INT",
            "DROP TABLE t",
            "SELECT * INTO copied FROM t",
            "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c",
            "WITH changed AS (DELETE FROM t RETURNING *) SELECT * FROM changed",
            "WITH changed AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM changed",
            "SELECT * FROM t FOR UPDATE",
            "EXPLAIN ANALYZE INSERT INTO t VALUES (1)",
            "COPY t FROM STDIN",
            "/* leading */ COPY t FROM STDIN",
            "COPY t TO '/tmp/out'",
            "DO $$ BEGIN INSERT INTO t VALUES (1); END $$",
            "CALL mutate()",
            "PREPARE w AS INSERT INTO t VALUES (1)",
            "EXECUTE w",
            "VACUUM t",
            "CHECKPOINT",
            "GRANT SELECT ON t TO user1",
            "SELECT 1; INSERT INTO t VALUES (1)",
            "BEGIN; INSERT INTO t VALUES (1)",
            "SELECT nextval('s')",
            "SELECT NEXTVAL('s')",
            "SELECT pg_catalog.nextval('s')",
            "SELECT setval('s', 10)",
            "SELECT id FROM t WHERE id < nextval('s')",
            "SELECT (SELECT setval('s', 1, false))",
            "unrecognized utility syntax",
        ] {
            assert!(!allowed(sql), "write/unknown statement admitted: {sql}");
        }
    }

    /// Spec P1.3: what a standby that is not ready still answers, and what it
    /// refuses with 55000 (every one of these is admitted by the shape rule).
    #[test]
    fn not_ready_standby_answers_status_and_refuses_data_reads() {
        use super::standby_statement_reads_data as reads;
        let udf = |name: &str| name.eq_ignore_ascii_case("my_udf");
        for sql in [
            "SELECT 1",
            "SELECT heliosdb_require_ready()",
            "SELECT pg_is_in_recovery()",
            "SELECT pg_is_in_recovery()::text",
            "SELECT pg_current_wal_lsn()::text",
            "SELECT pg_last_wal_replay_lsn()::text",
            "SELECT timeline_id::bigint FROM pg_control_checkpoint()",
            "SELECT * FROM heliosdb_standby_status",
            "SELECT relname FROM pg_catalog.pg_class",
            "SELECT table_name FROM information_schema.tables",
            "SELECT version()",
            "SHOW in_hot_standby",
            "SET application_name = 'heliosdb-proxy-health'",
            "RESET application_name",
            "BEGIN",
            "COMMIT",
            "",
        ] {
            assert!(allowed(sql), "precondition, admitted: {sql}");
            assert!(!reads(sql, udf), "status statement refused while not ready: {sql}");
        }
        for sql in [
            "SELECT * FROM t",
            "SELECT count(*) FROM t",
            "SELECT (SELECT count(*) FROM t)",
            "WITH c AS (SELECT 1) SELECT * FROM c",
            "SELECT * FROM public.t",
            "EXPLAIN SELECT * FROM t",
            "COPY t TO STDOUT",
            "SELECT my_udf()",
            "SELECT * FROM generate_series(1, 3)",
            "SELECT * FROM heliosdb_standby_status, t",
        ] {
            assert!(allowed(sql), "precondition, admitted: {sql}");
            assert!(reads(sql, udf), "data read served while not ready: {sql}");
        }
    }

    /// Spec P5.2 §2: `pg_promote` is in the always-answered set — the shape
    /// rule admits it and it is no data read, so the guard lets it reach
    /// the session's own answer in every posture (a standby that is not
    /// ready is refused by the promotion itself, naming its posture).
    #[test]
    fn pg_promote_is_always_answered_by_the_guard() {
        use super::standby_statement_reads_data as reads;
        let no_udf = |_: &str| false;
        for sql in [
            "SELECT pg_promote(true, 60)",
            "SELECT pg_promote(true, 5)",
            "SELECT pg_promote(false, 60)",
            "SELECT pg_promote(true)",
            "SELECT pg_promote()",
            "SELECT pg_catalog.pg_promote(true, 30)",
        ] {
            assert!(allowed(sql), "pg_promote refused by the shape rule: {sql}");
            assert!(!reads(sql, no_udf), "pg_promote counted as a data read: {sql}");
            assert!(
                matches!(super::parse_pg_promote(sql), Some(Ok(_))),
                "pg_promote not answered by the session: {sql}"
            );
        }
    }

    #[test]
    fn sqlstate_53000_maps_redo_log_full_errors() {
        use super::sqlstate_for_error;
        use crate::error::{Error, REDO_LOG_FULL_MARKER};

        let direct = Error::sql_state("53000", format!("the {REDO_LOG_FULL_MARKER}: timeout"));
        assert_eq!(sqlstate_for_error(&direct), "53000");

        let wrapped_txn = Error::Transaction(format!("Commit failed: the {REDO_LOG_FULL_MARKER}: timeout"));
        let wrapped_storage = Error::Storage(format!("the {REDO_LOG_FULL_MARKER}: checkpoint failed"));
        let wrapped_query = Error::QueryExecution(format!("statement refused: the {REDO_LOG_FULL_MARKER}"));
        for err in [wrapped_txn, wrapped_storage, wrapped_query] {
            assert_eq!(sqlstate_for_error(&err), "53000", "{err}");
        }
    }
}

#[cfg(test)]
mod returning_clause_tests {
    use super::has_top_level_returning_clause;

    #[test]
    fn column_or_table_named_returning_is_not_a_returning_clause() {
        for sql in [
            "UPDATE t SET returning = 88 WHERE id = 1",
            "UPDATE t SET v = 88 ORDER BY returning ASC LIMIT 1",
            "DELETE FROM t WHERE returning = 1",
            "DELETE FROM t returning",
            "INSERT INTO t(returning) VALUES (1)",
            "INSERT INTO t SELECT returning FROM u",
            "UPDATE t SET v = $$RETURNING id$$",
            "UPDATE t SET v = E'x\\'RETURNING id'",
            "UPDATE ret_tbl SET v = 2 * returning + 1 WHERE id = 1",
            "DELETE FROM ret_tbl WHERE 2 * returning - 1 = 999",
            "UPDATE ret_tbl SET v = 2 * returning * 3 WHERE id = 1",
            "ORDER BY 2 * returning + 1 LIMIT 1",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning::text",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning || 'x'",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning + 1",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning - 1",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning * 2",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning -> 'k'",
            "UPDATE ret_json SET v = 99 WHERE payload @? returning + 1",
            "INSERT INTO t (v) SELECT ALL returning + 1 FROM u",
            "INSERT INTO t (v) SELECT DISTINCT ALL returning + 1 FROM u",
            "INSERT INTO t (v) SELECT DISTINCT ON (id) returning + 1 FROM u",
            "DELETE FROM t WHERE 5 BETWEEN SYMMETRIC returning + 1 AND 10",
            "DELETE FROM t WHERE 5 BETWEEN ASYMMETRIC returning + 1 AND 10",
            "UPDATE t SET v = ts AT TIME ZONE returning || 'x'",
            "UPDATE t SET v = 2 OPERATOR(+) returning + 1 WHERE id = 1",
            "INSERT INTO t (v) SELECT id FROM u returning WINDOW w AS (ORDER BY id)",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY row_number() OVER () = 1",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY NOT flag",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY ? = 1",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY @ -5 < 0",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY .5 > 0",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY order = 1",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY at = 1",
            "DELETE FROM t returning LEFT JOIN u ON u.id = t.id",
            "DELETE FROM t returning LEFT OUTER JOIN u ON u.id = t.id",
            "DELETE FROM t returning RIGHT SEMI JOIN u ON u.id = t.id",
            "DELETE FROM t returning RIGHT ANTI JOIN u ON u.id = t.id",
            "UPDATE t SET v = 1 WHERE returning.col = 1",
        ] {
            assert!(!has_top_level_returning_clause(sql), "false positive for: {sql}");
        }
        for sql in [
            "UPDATE t SET v = 1 RETURNING returning",
            "UPDATE t SET returning = 1 RETURNING id",
            "INSERT INTO t(id) VALUES (1) RETURNING *",
            "INSERT INTO t VALUES (1) RETURNING *",
            "INSERT INTO t DEFAULT VALUES RETURNING *",
            "UPDATE t SET v = 1 RETURNING *, id",
            "UPDATE t SET v = 1 WHERE id = ? RETURNING *",
            "UPDATE t SET v = 1 WHERE id = ? RETURNING -1",
            "ORDER BY id LIMIT ? RETURNING +1",
            "UPDATE t SET v = 1 WHERE id = $1 RETURNING $2",
            "DELETE FROM t WHERE id = ? ORDER BY returning LIMIT ? RETURNING returning",
            "UPDATE t SET name = 'hello' RETURNING left(name, 2)",
            "UPDATE t SET name = 'world' RETURNING right(name, 2)",
            "UPDATE t SET v = 1 RETURNING ||/ 27",
            "UPDATE t SET v = 1 RETURNING .5",
            "DELETE FROM t LIMIT ALL RETURNING *",
            "INSERT INTO t SELECT a FROM u FETCH FIRST 5 ROWS ONLY RETURNING *",
            "INSERT INTO t SELECT a FROM u FOR UPDATE RETURNING *",
            "DELETE FROM zone RETURNING *",
            "DELETE FROM t returning RETURNING *",
            "UPDATE t SET v = 1 RETURNING qualify",
            "UPDATE t SET v = 1 RETURNING qualify + 1",
            "UPDATE t SET v = 1 RETURNING qualify IS NOT NULL",
            "UPDATE t SET v = 1 RETURNING qualify NOT IN (0)",
            "UPDATE t SET v = 1 RETURNING qualify::text",
            "UPDATE t SET v = 1 RETURNING prewhere IS NOT NULL",
            "UPDATE t SET v = 1 RETURNING left, right",
            "UPDATE t SET v = 1 RETURNING left",
            "UPDATE t SET v = 1 RETURNING right + 1",
            "UPDATE t SET v = 1 RETURNING left IS NOT NULL",
            "DELETE FROM t RETURNING returning - 1",
            "DELETE FROM t RETURNING (returning)",
            "DELETE FROM t RETURNING (id)",
            "/* c */ UPDATE t SET v = 1 RETURNING id",
        ] {
            assert!(has_top_level_returning_clause(sql), "missed RETURNING in: {sql}");
        }
    }
}
