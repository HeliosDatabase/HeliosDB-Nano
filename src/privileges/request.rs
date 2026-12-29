//! Who an HTTP request runs as.
//!
//! The HTTP listener authenticates a request before any handler sees it
//! (`api::http_auth`). The account it authenticated is published here for the
//! whole request ([`scope`]), and the statements the request runs are then
//! checked as that account: a role in the catalog is held to its grants, the
//! same as on the PostgreSQL wire; any other account is the server's own.
//!
//! A request has no session. The account travels in a task-local, which every
//! statement run inside the request's own task can read, whichever thread
//! polls it. Work a request hands to another thread takes the account along
//! with [`carry`].
//!
//! Beside the account a request may name the app user it acts for, by a
//! verified token ([`TokenUser`]). The account decides what the request may do
//! (endpoints, grants); the app user decides which rows row-level security
//! lets it reach (`tenant::TenantManager::rls_identity`).
//!
//! Only the SQL endpoints of the HTTP API run everything they do through the
//! statement gate. A role that is not a superuser may therefore reach those
//! and nothing else ([`attach_role_gate`]): every other endpoint (branch
//! management, the vector and document stores, agent memory, the application
//! sign-up API, the MCP endpoint) answers 403 for it.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use axum::extract::Request;
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Router;

use crate::EmbeddedDatabase;

/// The HTTP request a thread serves, as far as the privilege check cares.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Served {
    /// A request that carried no account (a `trust` listener, the MCP bearer
    /// token).
    Nameless,
    /// A request of the account the HTTP layer authenticated.
    Account(Arc<str>),
}

impl Served {
    fn account(&self) -> Option<&Arc<str>> {
        match self {
            Self::Account(name) => Some(name),
            Self::Nameless => None,
        }
    }
}

tokio::task_local! {
    /// The request this task serves.
    static REQUEST: Served;
}

thread_local! {
    /// The same, on a thread that runs part of a request outside its task.
    static CARRIED: RefCell<Option<Served>> = const { RefCell::new(None) };
}

/// Run one HTTP request as `account` (`None`: the request carried no account).
pub async fn scope<F: Future>(account: Option<&str>, request: F) -> F::Output {
    let served = account
        .filter(|name| !name.is_empty())
        .map_or(Served::Nameless, |name| Served::Account(Arc::from(name)));
    REQUEST.scope(served, request).await
}

thread_local! {
    /// A role pinned for the work running on this thread (an MCP tool call
    /// bound to a role). Outranks the request's own account.
    static PINNED: RefCell<Option<Arc<str>>> = const { RefCell::new(None) };
}

/// Run the statements of this thread as `role` until the guard drops: the
/// MCP server binds every tool call to the role it serves. The role is the
/// login of those statements exactly as an HTTP request's account is
/// (grants, row-level security, `current_user`), and [`carry`] takes it
/// along to another thread.
pub fn pin_account(role: &str) -> PinnedGuard {
    let previous = PINNED.with(|slot| slot.replace(Some(Arc::from(role))));
    PinnedGuard { previous }
}

/// Restores the thread's previous pinned role on drop.
#[derive(Debug)]
pub struct PinnedGuard {
    previous: Option<Arc<str>>,
}

impl Drop for PinnedGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        PINNED.with(|slot| *slot.borrow_mut() = previous);
    }
}

/// The app user a request acts for, as its verified token says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenUser {
    /// The database role the token names, whether or not it exists.
    pub role: Option<Arc<str>>,
    /// The user's id (`sub`); `None` for a token that names nobody.
    pub id: Option<Arc<str>>,
    /// The verified claims, as a JSON object.
    pub claims: Arc<str>,
}

impl TokenUser {
    /// A user no policy names: what a request is held to whose token could not
    /// be read.
    pub(crate) fn nobody() -> Self {
        Self {
            role: None,
            id: None,
            claims: Arc::from("{}"),
        }
    }

    /// What `current_setting('request.jwt.<name>')` answers.
    pub(crate) fn setting(&self, name: &str) -> Option<String> {
        match name {
            "claims" => Some(self.claims.to_string()),
            "claim.sub" => self.id.as_deref().map(ToString::to_string),
            "claim.role" => self.role.as_deref().map(ToString::to_string),
            _ => None,
        }
    }
}

tokio::task_local! {
    /// The app user the request of this task acts for.
    static USER: Arc<TokenUser>;
}

thread_local! {
    /// The same, on a thread outside the request's task.
    static CARRIED_USER: RefCell<Option<Arc<TokenUser>>> = const { RefCell::new(None) };
    /// How many [`OwnRights`] guards are alive on this thread.
    static OWN_RIGHTS: Cell<u32> = const { Cell::new(0) };
}

/// Run one HTTP request for the app user `user`.
pub(crate) async fn acting_for<F: Future>(user: Arc<TokenUser>, request: F) -> F::Output {
    USER.scope(user, request).await
}

/// The app user the calling thread works for, if its request carries a token.
pub fn token_user() -> Option<Arc<TokenUser>> {
    USER.try_with(Arc::clone)
        .ok()
        .or_else(|| CARRIED_USER.with(|slot| slot.borrow().clone()))
}

/// The app user whose rows the running statement is held to: [`token_user`],
/// except inside [`with_own_rights`].
pub(crate) fn row_user() -> Option<Arc<TokenUser>> {
    if OWN_RIGHTS.with(Cell::get) > 0 {
        return None;
    }
    token_user()
}

/// Work for `user` on this thread until the guard drops, where the request's
/// task cannot be read: a scoped thread, or the task of a WebSocket.
pub(crate) fn act_for(user: Option<Arc<TokenUser>>) -> ActingGuard {
    ActingGuard {
        previous: CARRIED_USER.with(|slot| slot.replace(user)),
    }
}

/// Restores the thread's previous app user on drop.
#[derive(Debug)]
pub(crate) struct ActingGuard {
    previous: Option<Arc<TokenUser>>,
}

impl Drop for ActingGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        CARRIED_USER.with(|slot| *slot.borrow_mut() = previous);
    }
}

/// Until the guard drops, statements on this thread are not held to the rows
/// of the app user: the server's own lookups, and the body of a `SECURITY
/// DEFINER` routine, which runs as its owner.
pub(crate) fn with_own_rights() -> OwnRights {
    OWN_RIGHTS.with(|depth| depth.set(depth.get().saturating_add(1)));
    OwnRights { _thread: PhantomData }
}

/// See [`with_own_rights`]. Bound to its thread.
#[derive(Debug)]
pub(crate) struct OwnRights {
    _thread: PhantomData<*const ()>,
}

impl Drop for OwnRights {
    fn drop(&mut self) {
        OWN_RIGHTS.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

fn with_request<T>(read: impl Fn(Option<&Served>) -> T) -> T {
    let pinned = PINNED.with(|slot| slot.borrow().clone());
    if let Some(role) = pinned {
        return read(Some(&Served::Account(role)));
    }
    match REQUEST.try_with(|served| read(Some(served))) {
        Ok(answer) => answer,
        // Not inside a request's task: a thread a request handed work to.
        Err(_) => CARRIED.with(|slot| read(slot.borrow().as_ref())),
    }
}

/// True while the calling thread serves an HTTP request.
pub fn in_request() -> bool {
    with_request(|served| served.is_some())
}

/// True while the calling thread serves an HTTP request of an authenticated
/// account. Borrowed, not cloned: asked once per statement.
pub fn account_is_set() -> bool {
    with_request(|served| served.and_then(Served::account).is_some())
}

/// The account of the HTTP request the calling thread serves, if any.
pub fn account() -> Option<Arc<str>> {
    with_request(|served| served.and_then(Served::account).cloned())
}

/// The request identity of the calling thread, to hand to another thread.
#[derive(Debug, Clone)]
pub struct Carried(Option<Served>);

/// Capture the request the calling thread serves, for work that continues on
/// another thread (`spawn_blocking`).
pub fn carry() -> Carried {
    Carried(with_request(|served| served.cloned()))
}

impl Carried {
    /// Install the captured request on this thread until the guard drops.
    pub fn enter(&self) -> CarriedGuard {
        let previous = CARRIED.with(|slot| slot.replace(self.0.clone()));
        CarriedGuard { previous }
    }
}

/// Restores the thread's previous request identity on drop.
#[derive(Debug)]
pub struct CarriedGuard {
    previous: Option<Served>,
}

impl Drop for CarriedGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        CARRIED.with(|slot| *slot.borrow_mut() = previous);
    }
}

/// True if `account` is held to its grants: a role in the catalog that is not
/// a superuser. A catalog that cannot be read answers true.
fn is_restricted(db: &EmbeddedDatabase, account: &str) -> bool {
    if crate::storage::is_reserved_role_name(account) {
        return false;
    }
    match super::catalog::snapshot(&db.storage) {
        Ok(snapshot) => snapshot.role(account).is_some_and(|role| !role.rolsuper),
        Err(_) => true,
    }
}

/// True for the endpoints whose every effect is a statement the gate checks:
/// the SQL endpoints, and the pages that only describe the server.
pub fn is_statement_endpoint(method: &Method, path: &str) -> bool {
    let segments: Vec<&str> = path.split('/').filter(|segment| !segment.is_empty()).collect();
    match segments.as_slice() {
        ["version"] | ["docs"] | ["openapi.json"] | ["v2"] | ["v3"] => method == Method::GET,
        ["v2", "pipeline"] | ["v3", "pipeline"] => method == Method::POST,
        ["graphql", "v1"] => matches!(*method, Method::GET | Method::POST),
        ["v1", "branches" | "databases", _, "query" | "execute"] => method == Method::POST,
        ["rest", "v1", "rpc", _] => matches!(*method, Method::GET | Method::POST),
        ["rest", "v1", table] => {
            *table != "rpc" && matches!(*method, Method::GET | Method::POST | Method::PATCH | Method::DELETE)
        }
        ["v1", "documents" | "agents" | "chat" | "schema", ..] => {
            matches!(*method, Method::GET | Method::POST | Method::PUT | Method::DELETE)
        }
        ["realtime", "v1", "websocket"] => *method == Method::GET,
        _ => false,
    }
}

fn refusal(account: &str) -> Response {
    let body = serde_json::json!({
        "error": "permission denied",
        "code": "42501",
        "message": format!(
            "permission denied: role \"{account}\" may use the SQL endpoints only \
             (/v1/branches/{{branch}}/query, /v1/branches/{{branch}}/execute, /rest/v1/{{table}}); \
             this endpoint needs a superuser"
        ),
    });
    (StatusCode::FORBIDDEN, axum::Json(body)).into_response()
}

/// Answer 403 when the request's account is a role that is not a superuser and
/// the endpoint does not run through the statement gate; run it otherwise.
pub(crate) async fn role_gate(db: Arc<EmbeddedDatabase>, request: Request, next: Next) -> Response {
    if let Some(account) = account() {
        if !is_statement_endpoint(request.method(), request.uri().path()) && is_restricted(&db, &account) {
            return refusal(&account);
        }
    }
    next.run(request).await
}

/// Keep a role that is not a superuser to the SQL endpoints of `router`.
/// Mount it inside the authentication layer (`api::attach_http_auth`), which
/// is what says who the request runs as.
pub fn attach_role_gate<S>(router: Router<S>, db: Arc<EmbeddedDatabase>) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.layer(axum::middleware::from_fn(move |request: Request, next: Next| {
        let db = Arc::clone(&db);
        async move { role_gate(db, request, next).await }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_sql_endpoints_and_the_descriptive_pages_are_statement_endpoints() {
        for (method, path) in [
            (Method::POST, "/v1/branches/main/query"),
            (Method::POST, "/v1/branches/dev/execute"),
            (Method::GET, "/rest/v1/orders"),
            (Method::POST, "/rest/v1/orders"),
            (Method::PATCH, "/rest/v1/orders"),
            (Method::DELETE, "/rest/v1/orders"),
            (Method::POST, "/rest/v1/rpc/f"),
            (Method::GET, "/rest/v1/rpc/f"),
            (Method::GET, "/v2"),
            (Method::POST, "/v2/pipeline"),
            (Method::GET, "/v3"),
            (Method::POST, "/v3/pipeline"),
            (Method::GET, "/graphql/v1"),
            (Method::POST, "/graphql/v1"),
            (Method::GET, "/v1/documents"),
            (Method::GET, "/realtime/v1/websocket"),
            (Method::GET, "/version"),
            (Method::GET, "/docs"),
            (Method::GET, "/openapi.json"),
        ] {
            assert!(is_statement_endpoint(&method, path), "{method} {path}");
        }
        for (method, path) in [
            (Method::GET, "/v1/branches/"),
            (Method::POST, "/v1/branches/"),
            (Method::DELETE, "/v1/branches/dev"),
            (Method::POST, "/v1/branches/dev/merge"),
            (Method::GET, "/v1/branches/main/query"),
            (Method::GET, "/v1/branches/main/tables"),
            (Method::POST, "/v1/branches/main/query/extra"),
            (Method::POST, "/rest/v1/rpc"),
            (Method::PUT, "/rest/v1/orders"),
            (Method::POST, "/v1/vectors/stores"),
            (Method::POST, "/auth/v1/signup"),
            (Method::POST, "/mcp"),
            (Method::GET, "/mcp/sse"),
            (Method::POST, "/version"),
        ] {
            assert!(!is_statement_endpoint(&method, path), "{method} {path}");
        }
    }

    fn user(role: &str) -> Arc<TokenUser> {
        Arc::new(TokenUser {
            role: Some(Arc::from(role)),
            id: Some(Arc::from("u1")),
            claims: Arc::from("{\"sub\":\"u1\"}"),
        })
    }

    #[tokio::test]
    async fn the_app_user_is_kept_beside_the_account_and_ends_with_the_request() {
        assert!(token_user().is_none());
        acting_for(user("web"), async {
            let _pin = pin_account("postgres");
            assert_eq!(row_user(), Some(user("web")), "a pin changes the account alone");
            {
                let _own = with_own_rights();
                let _nested = with_own_rights();
                assert_eq!(row_user(), None);
                assert_eq!(token_user(), Some(user("web")), "the token can still be read");
            }
            assert_eq!(row_user(), Some(user("web")));
        })
        .await;
        assert!(token_user().is_none());
        {
            let _acting = act_for(Some(user("web")));
            assert_eq!(row_user(), Some(user("web")));
        }
        assert!(row_user().is_none());
    }

    #[test]
    fn a_token_answers_for_the_settings_it_carries() {
        let user = user("web");
        assert_eq!(user.setting("claim.sub").as_deref(), Some("u1"));
        assert_eq!(user.setting("claim.role").as_deref(), Some("web"));
        assert_eq!(user.setting("claims").as_deref(), Some("{\"sub\":\"u1\"}"));
        assert_eq!(user.setting("claim.email"), None);
        assert_eq!(TokenUser::nobody().setting("claim.sub"), None);
    }

    #[test]
    fn no_request_no_account() {
        assert!(!in_request());
        assert!(!account_is_set());
        assert_eq!(account(), None);
    }

    #[test]
    fn a_carried_request_is_seen_on_the_thread_that_entered_it_and_restored_after() {
        let carried = Carried(Some(Served::Account(Arc::from("app"))));
        {
            let _guard = carried.enter();
            assert!(in_request());
            assert_eq!(account().as_deref(), Some("app"));
            let nameless = Carried(Some(Served::Nameless));
            {
                let _inner = nameless.enter();
                assert!(in_request());
                assert!(!account_is_set());
            }
            assert_eq!(account().as_deref(), Some("app"));
        }
        assert!(!in_request());
    }

    #[tokio::test]
    async fn the_account_is_visible_for_the_whole_request_and_not_outside_it() {
        assert!(!in_request());
        scope(Some("app"), async {
            assert_eq!(account().as_deref(), Some("app"));
            tokio::task::yield_now().await;
            assert!(account_is_set());
            let carried = carry();
            let seen = tokio::task::spawn_blocking(move || {
                let before = account();
                let _guard = carried.enter();
                (before, account())
            })
            .await
            .unwrap_or_default();
            assert_eq!(seen.0, None, "another thread does not see the request by itself");
            assert_eq!(seen.1.as_deref(), Some("app"));
        })
        .await;
        scope(None, async {
            assert!(in_request());
            assert!(!account_is_set());
        })
        .await;
        scope(Some(""), async {
            assert!(!account_is_set(), "an empty name is no account");
        })
        .await;
        assert!(!in_request());
    }
}
