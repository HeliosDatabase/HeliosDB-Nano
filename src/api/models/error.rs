//! API error types and HTTP status code mapping

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};

use crate::Error;

/// API error response
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiError {
    /// HTTP status code
    #[serde(skip)]
    pub status: StatusCode,

    /// Error type/category
    pub error: String,

    /// Optional SQLSTATE / machine error code (`HD001`, `HD002`, `HD003`)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,

    /// Human-readable error message
    pub message: String,

    /// Optional details for debugging
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<String>,

    /// Whether the client can safely retry the failed statement/transaction
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
}

impl ApiError {
    /// Create a new API error
    pub fn new(status: StatusCode, error: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            error: error.into(),
            code: None,
            message: message.into(),
            details: None,
            retryable: None,
        }
    }

    /// Create an API error with details
    pub fn with_details(
        status: StatusCode,
        error: impl Into<String>,
        message: impl Into<String>,
        details: impl Into<String>,
    ) -> Self {
        Self {
            status,
            error: error.into(),
            code: None,
            message: message.into(),
            details: Some(details.into()),
            retryable: None,
        }
    }

    /// Mark an API error as retryable (or non-retryable).
    pub fn with_retryable(mut self, retryable: bool) -> Self {
        self.retryable = Some(retryable);
        self
    }

    /// Create a bad request error (400)
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "BadRequest", message)
    }

    /// Create a not found error (404)
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "NotFound", message)
    }

    /// Create a conflict error (409)
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, "Conflict", message)
    }

    /// Create an internal server error (500)
    pub fn internal_server_error(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", message)
    }

    /// Create an internal server error (500) - shorthand alias
    pub fn internal(message: impl Into<String>) -> Self {
        Self::internal_server_error(message)
    }

    /// Create an unprocessable entity error (422)
    pub fn unprocessable_entity(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNPROCESSABLE_ENTITY, "UnprocessableEntity", message)
    }

    /// Create an unauthorized error (401)
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "Unauthorized", message)
    }

    /// Create a forbidden error (403): the caller is known and may not do this
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, "PermissionDenied", message)
    }
}

// Convert our domain Error to ApiError
impl From<Error> for ApiError {
    fn from(err: Error) -> Self {
        let branch_unavailable = err.is_branch_unavailable();
        // A statement the request's role may not run: 403, whatever error
        // kind carried the refusal out.
        if crate::privileges::gate::is_permission_error(&err) {
            return ApiError::forbidden(crate::privileges::gate::refusal_text(&err));
        }
        match err {
            // sprinter 6bc4a4040eb7 (B1): a route under `/v1/branches/:name/…`
            // naming a branch that is not active (never created, dropped,
            // merged) is a missing resource, not a failed statement.
            Error::QueryExecution(msg)
                if msg.contains(crate::session::role_limits::CONFIGURATION_LIMIT_EXCEEDED_MARKER) =>
            {
                ApiError::with_details(
                    StatusCode::TOO_MANY_REQUESTS,
                    "ConfigurationLimitExceeded",
                    msg,
                    "53400",
                )
            }
            Error::QueryExecution(msg) if msg.contains("audit log is not writable") => {
                ApiError::with_details(StatusCode::SERVICE_UNAVAILABLE, "AuditLogUnavailable", msg, "58030")
            }
            Error::QueryExecution(msg) if msg.contains(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE) => {
                ApiError::with_details(StatusCode::SERVICE_UNAVAILABLE, "AdminShutdown", msg, "57P01")
            }
            Error::QueryExecution(msg) if branch_unavailable => ApiError::not_found(msg),
            // B1 second fix pass: the branch is being dropped or merged right
            // now, or a DROP / MERGE timed out on its running statements —
            // retryable, PostgreSQL's 55006 object_in_use: 409 Conflict.
            Error::QueryExecution(msg)
                if msg.contains(crate::error::BRANCH_CLOSING_MARKER)
                    || msg.contains(crate::error::BRANCH_BUSY_MARKER)
                    // sprinter 6bc4a4040eb7 (B3 fix pass): an unfinished merge,
                    // or a table another transaction has written on the branch.
                    || msg.contains(crate::error::BRANCH_MERGE_PENDING_MARKER)
                    || msg.contains(crate::error::BRANCH_MERGE_BUSY_MARKER)
                    || msg.contains(crate::error::BRANCH_MERGE_KEY_CLAIMED_MARKER)
                    || msg.contains(crate::error::BRANCH_SCHEMA_RUNNING_MARKER)
                    || msg.contains(crate::error::BRANCH_TABLE_BUSY_MARKER)
                    // Spec R5.1: a table's writer lock not obtained in time.
                    || msg.contains(crate::error::TABLE_LOCK_TIMEOUT_MARKER)
                    // Spec R5.4: a row's write lock not obtained in time.
                    || msg.contains(crate::error::ROW_LOCK_TIMEOUT_MARKER) =>
            {
                ApiError::conflict(msg)
            }
            // B3 third fix pass: more than one atomic write can hold. Retrying the
            // same request cannot help, and the message says what can.
            Error::QueryExecution(msg)
                if msg.contains(crate::error::BRANCH_MATERIALIZE_TOO_LARGE_MARKER)
                    || msg.contains(crate::error::ATOMIC_REWRITE_TOO_LARGE_MARKER) =>
            {
                ApiError::bad_request(msg)
            }
            Error::Storage(msg) => {
                if msg.contains("not found") || msg.contains("does not exist") {
                    ApiError::not_found(msg)
                } else if msg.contains("already exists") {
                    ApiError::conflict(msg)
                } else {
                    ApiError::internal_server_error(msg)
                }
            }
            Error::SqlParse(msg) => ApiError::bad_request(msg),
            #[cfg(feature = "oads")]
            Error::QueryExecution(ref msg) if crate::oads::core::error::http_mapping_for_message(msg).is_some() => {
                if let Some((status_u16, err_name, code, retryable)) =
                    crate::oads::core::error::http_mapping_for_message(msg)
                {
                    let status = StatusCode::from_u16(status_u16).unwrap_or(StatusCode::UNPROCESSABLE_ENTITY);
                    let mut api_err = ApiError::with_details(status, err_name, msg.clone(), code);
                    api_err.code = Some(code.to_string());
                    if retryable {
                        api_err.retryable = Some(true);
                    }
                    api_err
                } else {
                    ApiError::unprocessable_entity(msg.clone())
                }
            }
            Error::QueryExecution(msg) => ApiError::unprocessable_entity(msg),
            Error::QueryTimeout(msg) => ApiError::new(StatusCode::REQUEST_TIMEOUT, "QueryTimeout", msg),
            Error::QueryCancelled(msg) => ApiError::new(
                StatusCode::from_u16(499).unwrap_or(StatusCode::BAD_REQUEST),
                "QueryCancelled",
                msg,
            ),
            Error::Transaction(msg) => ApiError::unprocessable_entity(msg),
            Error::TypeConversion(msg) => ApiError::bad_request(msg),
            Error::Config(msg) => ApiError::bad_request(msg),
            Error::Protocol(msg) => ApiError::bad_request(msg),
            Error::BranchMerge(msg) => ApiError::unprocessable_entity(msg),
            Error::MergeConflict(msg) => ApiError::conflict(msg),
            // A row the policies do not let the role write (42501, as on the wire).
            Error::ConstraintViolation(msg) if msg.contains("row-level security") => ApiError {
                code: Some("42501".to_string()),
                ..ApiError::forbidden(msg)
            },
            Error::ConstraintViolation(msg) => ApiError::conflict(msg),
            // Write-write or read-write serialization conflict — 409 Conflict; the
            // client retries the whole statement/transaction.
            Error::WriteConflict { .. } => ApiError::conflict(format!("{}", err)).with_retryable(true),
            Error::SerializationFailure { .. } => {
                let mut api_err =
                    ApiError::new(StatusCode::CONFLICT, "SerializationFailure", err.to_string()).with_retryable(true);
                api_err.details = err.serialization_detail();
                api_err
            }
            // Insufficient-privilege SQLSTATE (e.g. RLS write policy violation): 403.
            Error::Raised {
                ref sqlstate,
                ref message,
                ..
            } if sqlstate == "42501" => ApiError::forbidden(message.clone()),
            // A serialization conflict that nobody below runs again. Without a hint to retry,
            // part of the statement is committed.
            Error::Raised {
                sqlstate,
                message,
                detail,
                hint,
            } if sqlstate == "40001" => ApiError {
                status: StatusCode::CONFLICT,
                error: "SerializationFailure".to_string(),
                code: Some(sqlstate),
                message,
                details: detail,
                retryable: Some(hint.is_some()),
            },
            // Shard-node structured refusals (§9.2): 421 for HD001, 409 for HD002 / HD003.
            Error::Raised {
                sqlstate,
                message,
                detail,
                ..
            } if sqlstate == crate::shard::errors::SQLSTATE_WRONG_SHARD => ApiError {
                status: StatusCode::MISDIRECTED_REQUEST,
                error: "WrongShard".to_string(),
                code: Some(sqlstate),
                message,
                details: detail,
                retryable: Some(true),
            },
            Error::Raised {
                sqlstate,
                message,
                detail,
                ..
            } if sqlstate == crate::shard::errors::SQLSTATE_PIN_MISMATCH
                || sqlstate == crate::shard::errors::SQLSTATE_REFERENCE_WRITE =>
            {
                let kind = if sqlstate == crate::shard::errors::SQLSTATE_PIN_MISMATCH {
                    "ShardPinMismatch"
                } else {
                    "ReferenceTableWriteRefused"
                };
                ApiError {
                    status: StatusCode::CONFLICT,
                    error: kind.to_string(),
                    code: Some(sqlstate),
                    message,
                    details: detail,
                    retryable: None,
                }
            }
            // An error raised with its own SQLSTATE (RAISE, or a statement's
            // defined refusal): the caller's request could not be carried out.
            Error::Raised { .. } => ApiError::unprocessable_entity(format!("{}", err)),
            Error::Encryption(_)
            | Error::VectorIndex(_)
            | Error::MultiTenant(_)
            | Error::Audit(_)
            | Error::Compression(_)
            | Error::LockPoisoned(_)
            | Error::Generic(_) => ApiError::internal_server_error(format!("{}", err)),
            Error::Io(e) => ApiError::internal_server_error(format!("I/O error: {}", e)),
        }
    }
}

// Implement IntoResponse so ApiError can be returned from handlers
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = self.status;
        let body = Json(self);
        (status, body).into_response()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn test_api_error_creation() {
        let err = ApiError::bad_request("Invalid input");
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert_eq!(err.error, "BadRequest");
        assert_eq!(err.message, "Invalid input");
        assert!(err.details.is_none());
    }

    #[test]
    fn test_api_error_with_details() {
        let err = ApiError::with_details(
            StatusCode::BAD_REQUEST,
            "ValidationError",
            "Invalid branch name",
            "Branch name must be alphanumeric",
        );
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert_eq!(err.error, "ValidationError");
        assert_eq!(err.message, "Invalid branch name");
        assert_eq!(err.details, Some("Branch name must be alphanumeric".to_string()));
    }

    #[test]
    fn test_error_conversion_storage_not_found() {
        let domain_err = Error::storage("Branch 'dev' not found");
        let api_err: ApiError = domain_err.into();
        assert_eq!(api_err.status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn test_error_conversion_storage_exists() {
        let domain_err = Error::storage("Branch already exists");
        let api_err: ApiError = domain_err.into();
        assert_eq!(api_err.status, StatusCode::CONFLICT);
    }

    #[test]
    fn test_error_conversion_sql_parse() {
        let domain_err = Error::sql_parse("Invalid SQL syntax");
        let api_err: ApiError = domain_err.into();
        assert_eq!(api_err.status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_error_conversion_merge_conflict() {
        let domain_err = Error::merge_conflict("Conflicts detected");
        let api_err: ApiError = domain_err.into();
        assert_eq!(api_err.status, StatusCode::CONFLICT);
    }

    #[test]
    fn test_error_serialization() {
        let err = ApiError::bad_request("Test error");
        let json = serde_json::to_string(&err).unwrap();
        let deserialized: ApiError = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.error, "BadRequest");
        assert_eq!(deserialized.message, "Test error");
    }
}
