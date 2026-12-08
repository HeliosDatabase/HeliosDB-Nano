//! Session types and definitions
//!
//! This module contains the core types for multi-user session management:
//!
//! - [`SessionId`] - Unique identifier for database sessions
//! - [`Session`] - Active session state with isolation level and statistics
//! - [`User`] - User credentials with Argon2 password hashing
//! - [`IsolationLevel`] - Transaction isolation levels (ReadCommitted, RepeatableRead, Serializable)
//!
//! # Example
//!
//! ```rust,no_run
//! use heliosdb_nano::session::{User, Session, IsolationLevel};
//!
//! // Create a user with password
//! let user = User::new("alice", "secure_password");
//!
//! // Verify password
//! assert!(user.verify_password("secure_password"));
//!
//! // Create a session with snapshot isolation
//! let session = Session::new(user.id, IsolationLevel::RepeatableRead);
//! ```

use argon2::{
    password_hash::{rand_core::OsRng, PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Argon2,
};
use std::sync::atomic::{AtomicU64, Ordering};

/// Unique identifier for a database session
///
/// Each session gets a unique ID that is used to track the session's
/// state, transactions, and resource usage. Session IDs are monotonically
/// increasing and never reused within a database instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SessionId(pub u64);

impl SessionId {
    /// Generate a new unique session ID
    pub fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(1);
        Self(COUNTER.fetch_add(1, Ordering::SeqCst))
    }
}

impl Default for SessionId {
    fn default() -> Self {
        Self::new()
    }
}

/// User identifier
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct UserId(pub u64);

/// The ONE source of [`UserId`]s.
///
/// Module-scope, shared by every `User` constructor, for the same reason
/// `storage::transaction`'s `TXN_COUNTER` is: each constructor used to declare
/// its own function-scope `static COUNTER`, so the first `User::new` and the
/// first `User::new_passwordless` in a process both minted `UserId(1)` — and
/// [`super::manager::SessionManager`] keys `get_user_sessions` and
/// `enforce_quota` by that id, so two distinct users would have shared one
/// session list and one resource quota. Only `new_passwordless` has production
/// callers today, which is the only reason that has not been observed.
///
/// NEVER reintroduce a per-constructor counter. Any new constructor must draw
/// from this static.
static USER_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

/// User credentials
#[derive(Debug, Clone)]
pub struct User {
    pub id: UserId,
    pub name: String,
    pub password_hash: Option<String>,
}

impl User {
    /// Create a new user with Argon2-hashed password
    pub fn new(name: impl Into<String>, password: impl Into<String>) -> Self {
        let password_str = password.into();

        // Hash password with Argon2id (recommended variant)
        let password_hash = if password_str.is_empty() {
            None
        } else {
            let salt = SaltString::generate(&mut OsRng);
            let argon2 = Argon2::default();
            argon2
                .hash_password(password_str.as_bytes(), &salt)
                .ok()
                .map(|hash| hash.to_string())
        };

        Self {
            // Module-scope [`USER_ID_COUNTER`] — shared with `new_passwordless`.
            id: UserId(USER_ID_COUNTER.fetch_add(1, Ordering::SeqCst)),
            name: name.into(),
            password_hash,
        }
    }

    /// Create a user without a password (for internal/system use)
    pub fn new_passwordless(name: impl Into<String>) -> Self {
        Self {
            // Module-scope [`USER_ID_COUNTER`] — THE SAME atomic `User::new`
            // draws from, so the two constructors can never mint the same id.
            id: UserId(USER_ID_COUNTER.fetch_add(1, Ordering::SeqCst)),
            name: name.into(),
            password_hash: None,
        }
    }

    /// Verify a password against the stored hash
    /// Returns false if no password hash is set
    pub fn verify_password(&self, password: &str) -> bool {
        match &self.password_hash {
            Some(hash_str) => {
                if let Ok(parsed_hash) = PasswordHash::new(hash_str) {
                    Argon2::default()
                        .verify_password(password.as_bytes(), &parsed_hash)
                        .is_ok()
                } else {
                    false
                }
            }
            None => false,
        }
    }

    /// Check if the user has a password set
    pub fn has_password(&self) -> bool {
        self.password_hash.is_some()
    }

    /// Update the user's password
    pub fn set_password(&mut self, password: &str) {
        if password.is_empty() {
            self.password_hash = None;
        } else {
            let salt = SaltString::generate(&mut OsRng);
            let argon2 = Argon2::default();
            self.password_hash = argon2
                .hash_password(password.as_bytes(), &salt)
                .ok()
                .map(|hash| hash.to_string());
        }
    }
}

/// Isolation level for transactions
///
/// Controls how concurrent transactions interact with each other.
/// Higher isolation levels provide stronger consistency guarantees
/// at the cost of reduced concurrency.
///
/// # Isolation Level Comparison
///
/// | Level | Dirty Reads | Non-Repeatable Reads | Phantom Reads |
/// |-------|-------------|---------------------|---------------|
/// | ReadCommitted | No | Yes | Yes |
/// | RepeatableRead | No | No | Possible |
/// | Serializable | No | No | No |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationLevel {
    /// Read Committed isolation
    ///
    /// Each statement sees a fresh snapshot of committed data.
    /// Two identical queries in the same transaction may return
    /// different results if another transaction commits between them.
    ReadCommitted,
    /// Repeatable Read isolation (also known as Snapshot Isolation)
    ///
    /// The transaction sees a consistent snapshot taken at the start.
    /// All statements in the transaction see the same data, regardless
    /// of concurrent commits.
    RepeatableRead,
    /// Serializable isolation
    ///
    /// Provides full serializability with conflict detection.
    /// Transactions appear to execute one at a time, even when running
    /// concurrently. May abort transactions to prevent anomalies.
    Serializable,
}

impl IsolationLevel {
    /// Alias for `RepeatableRead` - commonly called Snapshot Isolation
    #[allow(non_upper_case_globals)]
    pub const Snapshot: Self = Self::RepeatableRead;
}

impl Default for IsolationLevel {
    fn default() -> Self {
        Self::ReadCommitted
    }
}

/// Reusable per-session `Transaction` slot for ReadCommitted clean commit recycling.
#[derive(Default)]
pub struct RecycledTxnSlot(pub(crate) Option<crate::storage::Transaction>);

impl Clone for RecycledTxnSlot {
    fn clone(&self) -> Self {
        Self(None)
    }
}

impl std::fmt::Debug for RecycledTxnSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("RecycledTxnSlot").field(&self.0.is_some()).finish()
    }
}

/// Active database session state
///
/// Represents an active connection to the database with its associated
/// transaction state, isolation level, and usage statistics.
///
/// # Lifecycle
///
/// 1. Session is created via [`EmbeddedDatabase::create_session`]
/// 2. Commands are executed within the session context
/// 3. Session is destroyed via [`EmbeddedDatabase::destroy_session`]
///
/// [`EmbeddedDatabase::create_session`]: crate::EmbeddedDatabase::create_session
/// [`EmbeddedDatabase::destroy_session`]: crate::EmbeddedDatabase::destroy_session
#[derive(Debug, Clone)]
pub struct Session {
    /// Unique session identifier
    pub id: SessionId,
    /// User who owns this session
    pub user_id: UserId,
    /// Effective isolation level of the active transaction (or `default_isolation` when idle).
    pub isolation_level: IsolationLevel,
    /// Session default isolation level (honoured on plain `BEGIN`; not altered by `BEGIN ISOLATION LEVEL ...`).
    pub default_isolation: IsolationLevel,
    /// True when the session default was set to `READ UNCOMMITTED` (served as `ReadCommitted`).
    pub default_read_uncommitted: bool,
    /// Session default `READ ONLY` characteristic (`SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY`).
    pub default_read_only: bool,
    /// Session default `DEFERRABLE` characteristic.
    pub default_deferrable: bool,
    /// Pending one-shot characteristics from `SET TRANSACTION ...` (MySQL pre-BEGIN).
    pub next_txn_modes: super::isolation::TransactionModes,
    /// True when the currently open transaction was requested as `READ UNCOMMITTED`.
    pub txn_read_uncommitted: bool,
    /// True when the currently open transaction is `READ ONLY`.
    pub txn_read_only: bool,
    /// True when the currently open transaction is `DEFERRABLE`.
    pub txn_deferrable: bool,
    /// True once at least one query/DML statement has executed inside the open transaction
    /// (`SET TRANSACTION` after this point is refused with SQLSTATE 25001).
    pub txn_query_started: bool,
    /// Last commit timestamp allocated by a committed transaction on this session (diagnostics/history checker).
    pub last_commit_ts: u64,
    /// R1.3-p2: per-session `synchronous_commit` override (PostgreSQL-
    /// compatible: `SET synchronous_commit = off|on`). `None` inherits
    /// `storage.durable_commit`; `Some(false)` skips the group-fsync wait
    /// (commits visible immediately, durable at the next group flush);
    /// `Some(true)` waits on the group fsync even when the storage default
    /// is non-durable.
    pub synchronous_commit: Option<bool>,
    /// Item 9: per-session `helios.fast_autocommit` opt-in (default `false`).
    /// When `true`, single-statement autocommit on this session commits
    /// non-blocking (visible immediately, durable at the next group flush),
    /// the same semantics as `synchronous_commit = off` but exposed as an
    /// independent capability a connection pool can flip. An explicit
    /// `synchronous_commit` override always wins over this flag.
    pub fast_autocommit: bool,
    /// Session `search_path` current schema (the first entry that is neither
    /// `public` nor `"$user"`). `None` = `public` (today's flat namespace).
    /// Per-session so concurrent wire connections never share one selector:
    /// connection A `SET search_path TO tenant_a` must never steer connection
    /// B's bare names. Threaded into planning by the `_for_session` paths (see
    /// `EmbeddedDatabase::session_schema_override_guard`).
    pub current_schema: Option<String>,
    /// Full ordered effective `search_path` for this session (I-SP): every
    /// entry in declared order, `"$user"` already expanded to the login user's
    /// schema, `public` kept in its position, duplicates removed. Empty = the
    /// default namespace (behaves exactly like the flat `public` path). Bare
    /// table references walk this list in order (see `Planner::resolve_table_ref`);
    /// `current_schema` above stays the FIRST non-`public` entry (the CREATE
    /// target + `current_schema()` scalar), so single-entry behavior is byte
    /// identical to before.
    pub search_path: Vec<String>,
    /// The login role/username this session authenticated as (wire startup
    /// `user` parameter), used to expand the `"$user"` `search_path` entry
    /// (I-USER). `None` on the embedded path, which has no login identity — a
    /// `"$user"` entry then resolves to nothing (dropped from the path).
    pub login_user: Option<String>,
    /// HDB-009: the same login name as [`Self::login_user`], pre-interned as an
    /// `Arc<str>` so the per-statement SQL-identity guard
    /// (`EmbeddedDatabase::session_statement_context_guard`) can install it
    /// with one atomic increment instead of allocating and copying the name on
    /// every statement of every wire connection. Always written together with
    /// `login_user` by [`Self::set_login`], the single writer of both.
    pub login_identity: Option<std::sync::Arc<str>>,
    /// GH#28: per-session `SET idle_session_timeout` override in milliseconds
    /// (`None` = inherit the listener's `[server] idle_session_timeout`).
    /// Lives on the session — never on the process-global `SessionSettings`
    /// registry — so connection A's override can never close connection B.
    pub idle_session_timeout_ms: Option<u64>,
    /// GH#28: per-session `SET idle_in_transaction_session_timeout` override
    /// in milliseconds (`None` = inherit the listener policy).
    pub idle_in_transaction_session_timeout_ms: Option<u64>,
    /// sprinter 6dc0cc115db9 + f4f5d450e816: the slice of this session's state
    /// that the STORAGE-LESS, SESSION-LESS expression evaluator must reach —
    /// `lastval()`, `pg_backend_pid()` and `application_name`.
    ///
    /// An `Arc` rather than plain fields because two of the three are WRITTEN
    /// from inside statement execution (`nextval()` and the SERIAL/IDENTITY
    /// fill both land on `lastval`), so the per-statement guard installs a
    /// clone of the HANDLE — one atomic increment — instead of a snapshot of
    /// the values. See `crate::session::scoped` for why this must never be a
    /// process global.
    pub scoped: std::sync::Arc<super::scoped::SessionScopedState>,
    /// Active transaction ID (None if no transaction in progress)
    pub active_txn: Option<u64>,
    /// Session creation timestamp (Unix epoch seconds)
    pub created_at: u64,
    /// Last activity timestamp (Unix epoch seconds)
    pub last_activity: u64,
    /// Cumulative session statistics
    pub stats: SessionStats,
    /// Recycled transaction allocation from the last clean RC commit on this session.
    pub(crate) recycled_txn: RecycledTxnSlot,
}

impl Session {
    /// Create a new session that belongs to no open database.
    ///
    /// Kept for the engine-less unit tests; every production path reaches
    /// [`Self::new_for_engine`] through
    /// [`SessionManager`](super::SessionManager), which carries the engine id.
    /// See `scoped::UNATTACHED_ENGINE` for what an unattached backend is
    /// visible to (nothing — fail closed).
    pub fn new(user_id: UserId, isolation_level: IsolationLevel) -> Self {
        Self::new_for_engine(user_id, isolation_level, super::scoped::UNATTACHED_ENGINE)
    }

    /// Create a new session on the open database `engine_instance`
    /// (`StorageEngine::instance_id()`) — sprinter 32ed4b9e0002.
    ///
    /// The id is stamped onto the session's backend at construction, which is
    /// what scopes `pg_stat_activity` to the database that is asking.
    pub fn new_for_engine(user_id: UserId, isolation_level: IsolationLevel, engine_instance: u64) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        Self {
            id: SessionId::new(),
            user_id,
            isolation_level,
            default_isolation: isolation_level,
            default_read_uncommitted: false,
            default_read_only: false,
            default_deferrable: false,
            next_txn_modes: super::isolation::TransactionModes::default(),
            txn_read_uncommitted: false,
            txn_read_only: false,
            txn_deferrable: false,
            txn_query_started: false,
            last_commit_ts: 0,
            synchronous_commit: None,
            fast_autocommit: false,
            current_schema: None,
            search_path: Vec::new(),
            login_user: None,
            login_identity: None,
            idle_session_timeout_ms: None,
            idle_in_transaction_session_timeout_ms: None,
            // Minting this registers a live backend in
            // `scoped::live_backends()` (the `pg_stat_activity` source) and
            // deregisters it when the last handle drops. It is stamped with the
            // open database it belongs to, so the view a DIFFERENT
            // `EmbeddedDatabase` in this process scans cannot list it
            // (sprinter 32ed4b9e0002).
            scoped: super::scoped::SessionScopedState::new_for_engine(engine_instance),
            active_txn: None,
            created_at: now,
            last_activity: now,
            stats: SessionStats::default(),
            recycled_txn: RecycledTxnSlot::default(),
        }
    }

    /// Maximum length, in bytes, of a published login name: PostgreSQL's
    /// `NAMEDATALEN - 1`, which is where PostgreSQL itself truncates an
    /// identifier.
    ///
    /// HDB-009: both wire listeners default to trust, so the name in a startup
    /// packet / handshake is asserted by the client and bounded only by the
    /// packet framing (1 MiB on the PG wire, 16 MiB on MySQL). That name is now
    /// cloned into a thread-local for every statement and compared on every
    /// result-cache probe, so leaving it unbounded would hand a client a
    /// per-statement cost it chooses. Truncating matches PostgreSQL and costs
    /// nothing.
    pub const LOGIN_NAME_MAX_BYTES: usize = 63;

    /// Publish this session's login identity: the name `current_user`,
    /// `session_user`, `current_role` and
    /// `current_setting('session_authorization')` report (HDB-009), and what a
    /// `"$user"` `search_path` entry expands to (I-USER).
    ///
    /// The ONLY writer of `login_user` / `login_identity`, so the two can never
    /// disagree. The name is truncated to [`Self::LOGIN_NAME_MAX_BYTES`] on a
    /// char boundary (never mid-UTF-8), and an empty name publishes no identity
    /// at all rather than an empty `current_user`.
    pub fn set_login(&mut self, login_user: Option<String>) {
        let published = login_user.and_then(|mut name| {
            if name.len() > Self::LOGIN_NAME_MAX_BYTES {
                let mut end = Self::LOGIN_NAME_MAX_BYTES;
                while end > 0 && !name.is_char_boundary(end) {
                    end -= 1;
                }
                name.truncate(end);
            }
            (!name.is_empty()).then_some(name)
        });
        self.login_identity = published.as_deref().map(std::sync::Arc::<str>::from);
        self.scoped.set_login_identity_mirror(self.login_identity.clone());
        // sprinter f4f5d450e816: republish onto the scoped state so
        // `pg_stat_activity.usename` reports the same name `current_user` does.
        // Routed through the ONE writer of the session identity so the view and
        // the scalar cannot drift.
        self.scoped.set_username(published.as_deref().unwrap_or(""));
        self.login_user = published;
    }

    /// Update last activity timestamp
    pub fn touch(&mut self) {
        self.last_activity = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
    }
}

/// Cumulative session statistics for monitoring and quota enforcement
///
/// Tracks all activity within a session including transaction counts,
/// query counts, and I/O statistics. Used for resource monitoring,
/// quota enforcement, and debugging.
#[derive(Debug, Clone, Default)]
pub struct SessionStats {
    /// Total transactions started in this session
    pub transactions_started: u64,
    /// Total transactions successfully committed
    pub transactions_committed: u64,
    /// Total transactions rolled back (explicit or due to error)
    pub transactions_aborted: u64,
    /// Total SQL statements executed
    pub queries_executed: u64,
    /// Total bytes read from storage
    pub bytes_read: u64,
    /// Total bytes written to storage
    pub bytes_written: u64,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn test_user_password_hashing() {
        let user = User::new("alice", "secret123");
        assert!(user.has_password());
        assert!(user.verify_password("secret123"));
        assert!(!user.verify_password("wrongpassword"));
        assert!(!user.verify_password(""));
    }

    #[test]
    fn test_user_empty_password() {
        let user = User::new("bob", "");
        assert!(!user.has_password());
        assert!(!user.verify_password(""));
        assert!(!user.verify_password("anypassword"));
    }

    #[test]
    fn test_user_passwordless() {
        let user = User::new_passwordless("system");
        assert!(!user.has_password());
        assert!(!user.verify_password("anypassword"));
    }

    #[test]
    fn test_user_set_password() {
        let mut user = User::new_passwordless("charlie");
        assert!(!user.has_password());

        user.set_password("newpassword");
        assert!(user.has_password());
        assert!(user.verify_password("newpassword"));

        user.set_password("");
        assert!(!user.has_password());
    }

    #[test]
    fn test_user_unique_ids() {
        let user1 = User::new("user1", "pass1");
        let user2 = User::new("user2", "pass2");
        assert_ne!(user1.id, user2.id);
    }

    #[test]
    fn test_session_creation() {
        let user = User::new("testuser", "testpass");
        let session = Session::new(user.id, IsolationLevel::ReadCommitted);
        assert_eq!(session.user_id, user.id);
        assert_eq!(session.isolation_level, IsolationLevel::ReadCommitted);
        assert!(session.active_txn.is_none());
    }
}
