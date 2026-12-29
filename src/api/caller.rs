//! Who sends an HTTP request, as its own token says.
//!
//! The HTTP listener authenticates the *account* of a request with Basic
//! authentication (`api::http_auth`). An application puts a second identity on
//! top of it: the token of the app user it acts for, in `Authorization: Bearer`,
//! in `apikey` / `x-api-key`, or in the `apikey` query parameter of `/rest/v1`.
//! [`Caller::resolve`] is the one place that reads that token. A token that does
//! not verify is refused with 401: a request never continues as if it had
//! carried none.

use axum::{
    async_trait,
    extract::{FromRequestParts, Query, Request, State},
    http::{header, request::Parts, HeaderMap, HeaderValue, Uri},
    middleware::Next,
    response::{IntoResponse, Response},
};
use std::sync::Arc;
use tracing::{error, warn};

use crate::api::{auth_bridge::AuthError, models::ApiError, server::AppState};
use crate::privileges::request::{self as served, TokenUser};

/// The role whose holder sees every row.
const SERVICE_ROLE: &str = "service_role";

/// The identity the token of a request names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Caller {
    /// No token: a direct client of the server, held to its account alone.
    Direct,
    /// A `service_role` token: every row.
    ServiceRole,
    /// The holder of any other token.
    User {
        /// The app user. `None` for a token that names nobody, such as an
        /// `anon` key.
        id: Option<String>,
        /// The database role the token carries.
        role: Option<String>,
        /// The verified claims, as a JSON object.
        claims: Arc<str>,
    },
}

tokio::task_local! {
    /// The caller a middleware verified for the request of this task.
    static VERIFIED: Caller;
}

/// The rows of a table with an owner column that a request may reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowScope<'a> {
    /// Every row.
    All,
    /// The rows this user owns.
    Owner(&'a str),
    /// None: the token names no user.
    Nobody,
}

impl Caller {
    /// The caller a middleware verified for the current HTTP request, if any.
    pub(crate) fn current() -> Option<Self> {
        VERIFIED.try_with(Clone::clone).ok()
    }

    /// The caller a verified token stands for.
    pub(crate) fn from_claims(id: Option<String>, role: Option<String>, claims: Arc<str>) -> Self {
        if role.as_deref() == Some(SERVICE_ROLE) {
            Self::ServiceRole
        } else {
            Self::User { id, role, claims }
        }
    }

    /// Whose rows row-level security lets the statements of the request reach,
    /// `None` when that is for its account to say.
    pub(crate) fn token_user(&self) -> Option<Arc<TokenUser>> {
        let Self::User { id, role, claims } = self else {
            return None;
        };
        Some(Arc::new(TokenUser {
            role: role.as_deref().map(Arc::from),
            id: id.as_deref().map(Arc::from),
            claims: Arc::clone(claims),
        }))
    }

    /// Do both name the same user in the same role? A renewed token does.
    pub(crate) fn is_same(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::User { id, role, .. },
                Self::User {
                    id: other_id,
                    role: other_role,
                    ..
                },
            ) => id == other_id && role == other_role,
            _ => self == other,
        }
    }

    /// The caller of a request with these headers. `keys` and `bearer` are
    /// tokens the request carries elsewhere (query parameters).
    ///
    /// Every token has to verify. A `service_role` token in any place decides;
    /// otherwise the Bearer token names the user, and without one the API key
    /// does, as behind a Supabase gateway.
    ///
    /// # Errors
    ///
    /// 401 for a token that does not verify.
    pub fn resolve(
        state: &AppState,
        headers: &HeaderMap,
        keys: &[String],
        bearer: Option<&str>,
    ) -> Result<Self, ApiError> {
        let Some(bridge) = &state.auth_bridge else {
            return Ok(Self::Direct);
        };
        // The middleware has read the tokens of this request already.
        if let Ok(caller) = VERIFIED.try_with(Clone::clone) {
            return Ok(caller);
        }
        let bearer = bearer_token(headers).or(bearer);
        let header_keys = ["apikey", "x-api-key"]
            .into_iter()
            .flat_map(|name| headers.get_all(name))
            // A value that is not text is no token this server issued.
            .map(|value| value.to_str().map_or("", str::trim));
        let mut seen: Vec<&str> = Vec::new();
        let mut caller = Self::Direct;
        for token in bearer
            .into_iter()
            .chain(header_keys)
            .chain(keys.iter().map(String::as_str))
        {
            // supabase-js sends one key in both places.
            if seen.contains(&token) {
                continue;
            }
            seen.push(token);
            let named = bridge.identify(token).map_err(refusal)?;
            if named == Self::ServiceRole || caller == Self::Direct {
                caller = named;
            }
        }
        if bridge.enforces_token_roles() {
            caller.check_role(state)?;
        }
        Ok(caller)
    }

    /// Refuse a token whose role cannot be held to its grants: one the
    /// database does not know, and a superuser.
    fn check_role(&self, state: &AppState) -> Result<(), ApiError> {
        let Self::User { role, .. } = self else {
            return Ok(());
        };
        let refused = |message: String| ApiError {
            code: Some("42501".to_string()),
            ..ApiError::forbidden(message)
        };
        let Some(role) = role else {
            return Err(refused("the token names no role".to_string()));
        };
        if !crate::storage::is_reserved_role_name(role) {
            let roles = crate::privileges::catalog::snapshot(&state.db.storage).map_err(ApiError::from)?;
            match roles.role(role) {
                None => return Err(refused(format!("role \"{role}\" of the token does not exist"))),
                Some(entry) if !entry.rolsuper => return Ok(()),
                Some(_) => {}
            }
        }
        Err(refused(format!(
            "role \"{role}\" of the token is a superuser, which a token cannot name"
        )))
    }

    /// The role that replaces the listener's account for the whole request,
    /// `None` when the account keeps deciding.
    fn enforced_role(&self, state: &AppState) -> Option<&str> {
        match self {
            Self::User { role, .. } if state.auth_bridge.as_ref()?.enforces_token_roles() => role.as_deref(),
            _ => None,
        }
    }

    /// The rows of a table with an owner column this caller reaches.
    pub fn row_scope(&self) -> RowScope<'_> {
        match self {
            Self::Direct | Self::ServiceRole => RowScope::All,
            Self::User { id: Some(id), .. } => RowScope::Owner(id),
            Self::User { id: None, .. } => RowScope::Nobody,
        }
    }

    /// The role the statements of the request run as: the account the listener
    /// authenticated, else the role of the token.
    pub fn sql_role(&self) -> Option<String> {
        if let Some(account) = crate::privileges::request::account() {
            return Some(account.to_string());
        }
        match self {
            Self::Direct => None,
            Self::ServiceRole => Some(SERVICE_ROLE.to_string()),
            Self::User { role, .. } => role.clone(),
        }
    }
}

/// The token of an `Authorization: Bearer` header, `""` when it cannot be read.
fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers.get_all(header::AUTHORIZATION).iter().find_map(|value| {
        let Ok(text) = value.to_str() else {
            return Some("");
        };
        let (scheme, token) = text.trim().split_once(' ').unwrap_or((text.trim(), ""));
        scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
    })
}

/// The answer for a token that names nobody.
fn refusal(err: AuthError) -> ApiError {
    if err.error == "database_error" {
        error!("user lookup failed: {err}");
        return ApiError::internal_server_error("The user of the token could not be looked up");
    }
    warn!("token refused: {err}");
    let message = if err.error == "token_expired" {
        "JWT expired".to_string()
    } else {
        err.to_string()
    };
    ApiError {
        code: Some("PGRST301".to_string()),
        ..ApiError::unauthorized(message)
    }
}

/// The tokens in the query parameters of a request: `apikey` of the table API,
/// and `apikey` or `token` of a WebSocket upgrade.
fn query_keys(uri: &Uri) -> Vec<String> {
    let websocket = uri.path() == "/realtime/v1/websocket";
    if !websocket && !uri.path().starts_with("/rest/v1/") {
        return Vec::new();
    }
    // A query string that does not decode is refused by the handler.
    Query::<Vec<(String, String)>>::try_from_uri(uri).map_or_else(
        |_| Vec::new(),
        |Query(params)| {
            params
                .into_iter()
                .filter_map(|(name, value)| (name == "apikey" || (websocket && name == "token")).then_some(value))
                .collect()
        },
    )
}

/// Resolve the caller before the handler runs, so that a route which does not
/// look at the caller refuses a token that does not verify as well.
pub async fn verify_caller(State(state): State<AppState>, request: Request, next: Next) -> Response {
    // A webhook carries the secret of its sender, not the token of a user.
    if request.uri().path().starts_with("/v1/webhooks/") {
        return next.run(request).await;
    }
    match Caller::resolve(&state, request.headers(), &query_keys(request.uri()), None) {
        Ok(caller) => run_for(caller, &state, request, next).await,
        Err(err) => {
            let mut response = err.into_response();
            if response.status() == axum::http::StatusCode::UNAUTHORIZED {
                response.headers_mut().insert(
                    header::WWW_AUTHENTICATE,
                    HeaderValue::from_static("Bearer error=\"invalid_token\""),
                );
            }
            response
        }
    }
}

/// [`verify_caller`] for the routes that refuse a token in the format of their
/// own protocol: the handler is reached with such a token, and until it answers
/// the request reaches no row that a policy protects.
pub async fn name_caller(State(state): State<AppState>, request: Request, next: Next) -> Response {
    match Caller::resolve(&state, request.headers(), &query_keys(request.uri()), None) {
        Ok(caller) => run_for(caller, &state, request, next).await,
        Err(_) => served::acting_for(Arc::new(TokenUser::nobody()), next.run(request)).await,
    }
}

/// Run the request for `caller`: its rows are those of the token's user, and
/// with `[api] enforce_token_roles` its account is the token's role as well.
async fn run_for(caller: Caller, state: &AppState, mut request: Request, next: Next) -> Response {
    let role = caller.enforced_role(state).map(ToString::to_string);
    let user = caller.token_user();
    request.extensions_mut().insert(caller.clone());
    let run = async {
        match role {
            Some(role) => {
                let gated = served::role_gate(Arc::clone(&state.db), request, next);
                served::scope(Some(&role), gated).await
            }
            None => next.run(request).await,
        }
    };
    let run = VERIFIED.scope(caller, run);
    match user {
        Some(user) => served::acting_for(user, run).await,
        None => run.await,
    }
}

#[async_trait]
impl FromRequestParts<AppState> for Caller {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, ApiError> {
        if let Some(caller) = parts.extensions.get::<Self>() {
            return Ok(caller.clone());
        }
        Self::resolve(state, &parts.headers, &query_keys(&parts.uri), None)
    }
}
