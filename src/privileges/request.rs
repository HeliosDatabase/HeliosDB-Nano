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
//! Only the SQL endpoints of the HTTP API run everything they do through the
//! statement gate. A role that is not a superuser may therefore reach those
//! and nothing else ([`attach_role_gate`]): every other endpoint (branch
//! management, the vector and document stores, agent memory, the application
//! sign-up API, the MCP endpoint) answers 403 for it.

use std::cell::RefCell;
use std::future::Future;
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
