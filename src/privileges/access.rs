//! Who a statement runs as.
//!
//! Three cases, decided in one place ([`current_principal`]):
//!
//! * [`Principal::Unrestricted`]: an in-process caller with no session identity
//!   (the embedded API, the REPL) and the engine's own background work. The
//!   process owns the data files; checking it would protect nothing.
//! * [`Principal::Anonymous`]: a statement that arrived on a network surface
//!   whose session carries no authenticated role. Refused for everything that
//!   needs a privilege.
//! * [`Principal::Role`]: a named role. Checked.
//!
//! The login of a wire connection is its session's; an HTTP request has no
//! session, and its login is the account the HTTP listener authenticated
//! ([`super::request`]).
//!
//! The session's own half of this state ([`SessionAccess`]) lives on
//! `SessionScopedState`, which every statement entry point already installs as
//! a thread-local, so the planner, the executor and the expression evaluator
//! all read the same answer without a session handle.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;

use crate::storage::StorageEngine;

/// The bootstrap superuser. An object with no recorded owner belongs to it.
pub const BOOTSTRAP_SUPERUSER: &str = "postgres";

/// The role name recorded as grantor for a grant issued without a role
/// identity (the embedded API, an operator account).
pub const SERVICE_GRANTOR: &str = "helios";

const LOGIN_UNCLASSIFIED: u8 = 0;
const LOGIN_CATALOG_ROLE: u8 = 1;
const LOGIN_OPERATOR: u8 = 2;

/// The principal a privilege decision is made for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Principal {
    /// In-process use with no session identity, and engine-internal work.
    Unrestricted,
    /// A network surface with no authenticated role.
    Anonymous,
    /// A named role.
    Role {
        /// The role's name.
        name: Arc<str>,
        /// The login names no role in the catalog: it is the server's own
        /// account (the account given at start, or a name a trust listener
        /// accepted) and is treated as the bootstrap superuser. Decided once
        /// per login, so dropping a role does not promote its open sessions.
        operator: bool,
    },
}

impl Principal {
    /// The role name, when there is one.
    pub fn name(&self) -> Option<&str> {
        match self {
            Principal::Role { name, .. } => Some(name),
            _ => None,
        }
    }

    /// True when this principal is unconditionally a superuser without consulting
    /// the privilege catalog (`Unrestricted`, `operator: true`, or a built-in
    /// reserved role other than `public`).
    #[inline]
    pub fn is_unconditional_superuser(&self) -> bool {
        match self {
            Principal::Unrestricted => true,
            Principal::Anonymous => false,
            Principal::Role { operator: true, .. } => true,
            Principal::Role { name, .. } => {
                name.as_ref() != super::catalog::PUBLIC && crate::storage::is_reserved_role_name(name)
            }
        }
    }
}

/// Per-session privilege state. One per connection (and one for the embedded
/// handle), reached through `SessionScopedState::access`.
#[derive(Debug, Default)]
pub struct SessionAccess {
    /// The session belongs to a network listener. Without a login identity it
    /// is [`Principal::Anonymous`], never unrestricted.
    network: AtomicBool,
    /// `SET ROLE` target.
    role: parking_lot::RwLock<Option<Arc<str>>>,
    /// `SET SESSION AUTHORIZATION` target.
    authorization: parking_lot::RwLock<Option<Arc<str>>>,
    /// Lock-free mirror of "either override is set".
    overridden: AtomicBool,
    /// Whether the login names a catalog role; see [`Principal::Role`].
    login_kind: AtomicU8,
    /// Bumped on every change to network/override/login posture so per-session caches invalidate in O(1).
    epoch: AtomicU64,
}

impl SessionAccess {
    #[inline]
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// Mark the session as belonging to a network listener.
    pub fn mark_network(&self) {
        self.network.store(true, Ordering::Release);
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// True for a session a network listener created.
    pub fn is_network(&self) -> bool {
        self.network.load(Ordering::Acquire)
    }

    /// The login identity changed: classify it again on its next statement,
    /// and drop any role the previous identity had switched to.
    pub fn reset_login(&self) {
        self.login_kind.store(LOGIN_UNCLASSIFIED, Ordering::Release);
        self.clear_overrides();
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// The `SET ROLE` target, if any.
    pub fn role(&self) -> Option<Arc<str>> {
        if !self.overridden.load(Ordering::Acquire) {
            return None;
        }
        self.role.read().clone()
    }

    /// The `SET SESSION AUTHORIZATION` target, if any.
    pub fn authorization(&self) -> Option<Arc<str>> {
        if !self.overridden.load(Ordering::Acquire) {
            return None;
        }
        self.authorization.read().clone()
    }

    /// True while `SET ROLE` or `SET SESSION AUTHORIZATION` is in effect.
    pub fn is_overridden(&self) -> bool {
        self.overridden.load(Ordering::Acquire)
    }

    pub(crate) fn set_role(&self, role: Option<&str>) {
        *self.role.write() = role.map(Arc::<str>::from);
        self.refresh_overridden();
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn set_authorization(&self, role: Option<&str>) {
        *self.authorization.write() = role.map(Arc::<str>::from);
        // PostgreSQL: changing the session authorization resets the role.
        *self.role.write() = None;
        self.refresh_overridden();
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// Reset both `SET ROLE` and `SET SESSION AUTHORIZATION` overrides.
    pub(crate) fn clear_overrides(&self) {
        if !self.is_overridden() {
            return;
        }
        *self.role.write() = None;
        *self.authorization.write() = None;
        self.overridden.store(false, Ordering::Release);
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    fn refresh_overridden(&self) {
        let any = self.role.read().is_some() || self.authorization.read().is_some();
        self.overridden.store(any, Ordering::Release);
    }

    #[inline]
    pub(crate) fn cached_login_is_operator(&self) -> Option<bool> {
        match self.login_kind.load(Ordering::Acquire) {
            LOGIN_CATALOG_ROLE => Some(false),
            LOGIN_OPERATOR => Some(true),
            _ => None,
        }
    }

    /// Whether `login` is an operator account (names no catalog role). Decided
    /// on the first statement after login and remembered.
    pub(crate) fn login_is_operator(&self, login: &str, storage: &StorageEngine) -> bool {
        match self.login_kind.load(Ordering::Acquire) {
            LOGIN_CATALOG_ROLE => false,
            LOGIN_OPERATOR => true,
            _ => {
                let operator = !names_a_role(storage, login);
                let kind = if operator { LOGIN_OPERATOR } else { LOGIN_CATALOG_ROLE };
                self.login_kind.store(kind, Ordering::Release);
                operator
            }
        }
    }
}

/// True if `name` is a built-in role or a role in the catalog. A catalog that
/// cannot be read answers true, so the name is checked as an ordinary role
/// (and denied) instead of being promoted.
fn names_a_role(storage: &StorageEngine, name: &str) -> bool {
    if crate::storage::is_reserved_role_name(name) {
        return true;
    }
    storage.catalog().role_exists(name).unwrap_or(true)
}

/// The session's identity before `SET ROLE`: what `session_user` answers and
/// what decides which roles the session may switch to.
pub fn session_principal(storage: &StorageEngine) -> Principal {
    let scoped = crate::session_scoped_state_tls();
    let access = scoped.as_ref().map(|state| state.access());
    if let Some(authorization) = access.and_then(SessionAccess::authorization) {
        return Principal::Role {
            name: authorization,
            operator: false,
        };
    }
    login_principal(storage, access)
}

/// The authenticated identity, ignoring `SET ROLE` and
/// `SET SESSION AUTHORIZATION`.
pub fn login_principal(storage: &StorageEngine, access: Option<&SessionAccess>) -> Principal {
    match crate::session_login_user_tls() {
        Some(name) => {
            let operator = match access {
                Some(access) => access.login_is_operator(&name, storage),
                None => !names_a_role(storage, &name),
            };
            Principal::Role { name, operator }
        }
        None if access.is_some_and(SessionAccess::is_network) => Principal::Anonymous,
        // An HTTP request has no session: the account its listener
        // authenticated is the login, classified for each statement.
        None => match super::request::account() {
            Some(name) => {
                let operator = !names_a_role(storage, &name);
                Principal::Role { name, operator }
            }
            None => Principal::Unrestricted,
        },
    }
}

thread_local! {
    /// Whom this thread's statements are checked as, instead of the session's role.
    static ACTING_AS: std::cell::RefCell<Option<Principal>> = const { std::cell::RefCell::new(None) };
}

pub(crate) type SetAsideForUserCode = crate::user_code::SetAside<Option<Principal>>;

/// A routine is checked as whoever the session is, also where the engine runs the
/// statement that calls it as somebody else ([`crate::user_code`]).
pub(crate) fn set_aside_for_user_code() -> SetAsideForUserCode {
    crate::user_code::SetAside::of(&ACTING_AS)
}

/// Until this drops, statements on this thread are checked as somebody else.
#[must_use]
pub(crate) struct ActingAs(Option<Principal>);

/// Run what a statement brings about, but its user did not write, as `principal`: a
/// partition is created for the owner of its parent, whoever inserts the row that needs it.
pub(crate) fn act_as(principal: Principal) -> ActingAs {
    ActingAs(ACTING_AS.with(|acting| acting.replace(Some(principal))))
}

impl Drop for ActingAs {
    fn drop(&mut self) {
        let before = self.0.take();
        ACTING_AS.with(|acting| *acting.borrow_mut() = before);
    }
}

/// Who the statement running on this thread is checked as.
pub fn current_principal(storage: &StorageEngine) -> Principal {
    if let Some(principal) = ACTING_AS.with(|acting| acting.borrow().clone()) {
        return principal;
    }
    let scoped = crate::session_scoped_state_tls();
    let access = scoped.as_ref().map(|state| state.access());
    if let Some(access) = access {
        if access.is_overridden() {
            if let Some(role) = access.role() {
                return Principal::Role {
                    name: role,
                    operator: false,
                };
            }
            if let Some(authorization) = access.authorization() {
                return Principal::Role {
                    name: authorization,
                    operator: false,
                };
            }
        }
    }
    login_principal(storage, access)
}

/// True when nothing on this thread names a role or a network session: the
/// statement is unrestricted and no catalog needs to be read. The cheap first
/// question every entry point asks.
pub fn nothing_to_check() -> bool {
    if !crate::session_login_user_is(None) || super::request::account_is_set() {
        return false;
    }
    // Borrowed, not cloned: this runs per statement and per sequence call.
    crate::SESSION_SCOPED_STATE.with(|slot| match slot.borrow().as_ref() {
        Some(state) => {
            let access = state.access();
            !access.is_network() && !access.is_overridden()
        }
        None => true,
    })
}

/// Fast lock-free check whether the current statement's principal bypasses all
/// privilege checks without loading `privileges::catalog::snapshot`.
#[inline]
pub fn current_is_unconditional_superuser(storage: &StorageEngine) -> bool {
    nothing_to_check() || current_principal(storage).is_unconditional_superuser()
}

/// Resolve the active `Principal` directly from an explicit `SessionScopedState`
/// without requiring thread-local scoped guards to be installed.
pub fn scoped_principal(
    state: &crate::session::scoped::SessionScopedState,
    storage: &StorageEngine,
) -> Principal {
    if let Some(principal) = ACTING_AS.with(|acting| acting.borrow().clone()) {
        return principal;
    }
    if super::request::account_is_set() {
        return current_principal(storage);
    }
    let access = state.access();
    if access.is_overridden() {
        if let Some(role) = access.role() {
            return Principal::Role {
                name: role,
                operator: false,
            };
        }
        if let Some(authorization) = access.authorization() {
            return Principal::Role {
                name: authorization,
                operator: false,
            };
        }
    }
    match state.login_identity_arc() {
        Some(name) => {
            let operator = access.login_is_operator(&name, storage);
            Principal::Role { name, operator }
        }
        None if access.is_network() => Principal::Anonymous,
        None => Principal::Unrestricted,
    }
}

/// Fast lock-free check whether `state` represents an anonymous network session
/// with no authenticated role.
#[inline]
pub fn scoped_is_anonymous(
    state: &crate::session::scoped::SessionScopedState,
    storage: &StorageEngine,
) -> bool {
    if super::request::account_is_set() {
        return false;
    }
    let access = state.access();
    if !access.is_network() || access.is_overridden() {
        return false;
    }
    if state.login_identity_arc().is_some() {
        return false;
    }
    matches!(scoped_principal(state, storage), Principal::Anonymous)
}

/// Fast lock-free check against an explicit `SessionScopedState` and optional
/// login identity without installing thread-local scoped guards first.
#[inline]
pub fn scoped_is_unconditional_superuser(
    state: &crate::session::scoped::SessionScopedState,
    login_user: Option<&str>,
    storage: &StorageEngine,
) -> bool {
    if super::request::account_is_set() {
        return false;
    }
    let access = state.access();
    if access.is_overridden() {
        return false;
    }
    match login_user {
        Some(name) => {
            (name != super::catalog::PUBLIC && crate::storage::is_reserved_role_name(name))
                || access.login_is_operator(name, storage)
        }
        None => !access.is_network(),
    }
}

#[inline]
pub fn scoped_is_unconditional_superuser_fast(
    state: &crate::session::scoped::SessionScopedState,
    storage: &StorageEngine,
) -> bool {
    if super::request::account_is_set() {
        return false;
    }
    let access = state.access();
    if access.is_overridden() {
        return false;
    }
    match state.login_superuser_code() {
        0 => !access.is_network(),
        1 => true,
        _ => match access.cached_login_is_operator() {
            Some(op) => op,
            None => state
                .login_identity_arc()
                .is_some_and(|login| access.login_is_operator(&login, storage)),
        },
    }
}

/// What `current_user` / `current_role` / `user` answer.
pub fn current_user_name() -> String {
    let scoped = crate::session_scoped_state_tls();
    if let Some(access) = scoped.as_ref().map(|state| state.access()) {
        if let Some(role) = access.role().or_else(|| access.authorization()) {
            return role.to_string();
        }
    }
    login_name()
}

/// The login name: a session's, else the account of the HTTP request being
/// served, else the service user.
fn login_name() -> String {
    crate::session_login_user_tls()
        .or_else(super::request::account)
        .map_or_else(|| "heliosdb".to_string(), |login| login.to_string())
}

/// What `session_user` and `current_setting('session_authorization')` answer.
pub fn session_user_name() -> String {
    let scoped = crate::session_scoped_state_tls();
    if let Some(authorization) = scoped.as_ref().and_then(|state| state.access().authorization()) {
        return authorization.to_string();
    }
    login_name()
}

/// True while the running statement's role is not its session's login (`SET
/// ROLE`, `SET SESSION AUTHORIZATION`, the account of an HTTP request), or the
/// request acts for the user of a token: the shared result cache, which tags
/// entries by session login, is bypassed.
pub fn role_override_active() -> bool {
    super::request::account_is_set()
        || super::request::token_user().is_some()
        || crate::SESSION_SCOPED_STATE.with(|slot| {
            slot.borrow()
                .as_ref()
                .is_some_and(|state| state.access().is_overridden())
        })
}
