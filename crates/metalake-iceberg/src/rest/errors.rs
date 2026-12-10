//! A failure, as an Iceberg client reads it (REST-2). The code is a contract: a client rebuilds its commit on a 409, and on
//! a 5xx it cannot know whether its commit went in and cleans nothing. So 409 means that nothing was applied, and what is
//! not known is a 5xx.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use metalake::ErrorKind;
use serde_json::json;

use crate::apply::{ApplyError, Refused};

/// What a request failed with: its code, the name of the exception a client raises, and what to tell the person.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Failure {
    code: StatusCode,
    kind: &'static str,
    message: String,
}

impl Failure {
    fn new(code: StatusCode, kind: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            kind,
            message: message.into(),
        }
    }

    /// A bearer that is not the server's token: the engine was given another (REST-10).
    pub(crate) fn unknown_token() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "NotAuthorizedException",
            "the token is not this server's: connect the engine again from the lake",
        )
    }

    /// Credentials asked for by a request no token makes a writer's (REST-11).
    pub(crate) fn credentials_refused() -> Self {
        Self::new(
            StatusCode::FORBIDDEN,
            "ForbiddenException",
            "credentials for a table's files go to a request that bears the lake's token: connect the engine from the lake",
        )
    }

    /// Credentials a store's token service did not mint.
    pub(crate) fn not_minted(message: impl Into<String>) -> Self {
        let message = format!("credentials could not be minted: {}", message.into());
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailableException", message)
    }

    pub(crate) fn no_route() -> Self {
        Self::new(StatusCode::NOT_FOUND, "NoSuchEndpointException", "no such route")
    }

    // The messages are Iceberg's: a client, and Iceberg's own compatibility kit, read them as its catalogs word them.

    /// `name` as a client names it, its namespace's levels and its own name joined with dots.
    pub(crate) fn already_exists(name: &str) -> Self {
        let message = format!("Table already exists: {name}");
        Self::new(StatusCode::CONFLICT, "AlreadyExistsException", message)
    }

    pub(crate) fn no_table(name: &str) -> Self {
        let message = format!("Table does not exist: {name}");
        Self::new(StatusCode::NOT_FOUND, "NoSuchTableException", message)
    }

    /// Whether a commit was refused because the state moved.
    pub(crate) fn is_conflict(&self) -> bool {
        self.code == StatusCode::CONFLICT
    }

    pub(crate) fn namespace_exists(name: &str) -> Self {
        let message = format!("Namespace already exists: {name}");
        Self::new(StatusCode::CONFLICT, "AlreadyExistsException", message)
    }

    pub(crate) fn namespace_not_empty(name: &str) -> Self {
        let message = format!("namespace {name} is not empty");
        Self::new(StatusCode::CONFLICT, "NamespaceNotEmptyException", message)
    }

    pub(crate) fn no_namespace(name: &str) -> Self {
        let message = format!("Namespace does not exist: {name}");
        Self::new(StatusCode::NOT_FOUND, "NoSuchNamespaceException", message)
    }

    /// A prefix, or a warehouse asked for, that names no branch or tag of the lake (I6).
    pub(crate) fn no_ref(name: &str) -> Self {
        let message = format!("no ref {name}: the warehouse names a branch or a tag of the lake");
        Self::new(StatusCode::NOT_FOUND, "NotFoundException", message)
    }

    /// A session that has said no ref to this server: one that names its ref first, as `lake.on` does, is known (I6).
    pub(crate) fn no_session(id: &str, code: StatusCode) -> Self {
        let message = format!("no session {id} here: the session says its ref first, as lake.on(...) does");
        let kind = if code == StatusCode::BAD_REQUEST {
            "BadRequestException"
        } else {
            "NotFoundException"
        };
        Self::new(code, kind, message)
    }

    /// A session's ref set by a request that does not bear the lake's token.
    pub(crate) fn session_refused() -> Self {
        Self::new(
            StatusCode::FORBIDDEN,
            "ForbiddenException",
            "a session's ref is set by a request that bears the lake's token",
        )
    }

    /// The same, asked for of `GET /v1/config`, which answers a 400 for what it is asked wrongly.
    pub(crate) fn no_warehouse(name: &str) -> Self {
        let message = format!("no ref {name}: the warehouse names a branch or a tag of the lake");
        Self::new(StatusCode::BAD_REQUEST, "BadRequestException", message)
    }

    /// A warehouse that names a catalog the ref has not (I7): `catalog`, `catalog@ref` or `catalog@session:<id>`.
    pub(crate) fn no_catalog(catalog: &str, on: &str) -> Self {
        let message =
            format!("no catalog {catalog} on {on}: the warehouse is catalog, catalog@ref or catalog@session:<id>");
        Self::new(StatusCode::BAD_REQUEST, "BadRequestException", message)
    }
}

/// The code and exception of what the protocol answered.
fn of_protocol(kind: ErrorKind) -> (StatusCode, &'static str) {
    match kind {
        ErrorKind::Conflict | ErrorKind::Serialization => (StatusCode::CONFLICT, "CommitFailedException"),
        ErrorKind::Invalid | ErrorKind::Unsupported => (StatusCode::BAD_REQUEST, "BadRequestException"),
        ErrorKind::Permission => (StatusCode::FORBIDDEN, "ForbiddenException"),
        ErrorKind::Unknown => (StatusCode::GATEWAY_TIMEOUT, "CommitStateUnknownException"),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "ServerErrorException"),
    }
}

impl From<metalake::Error> for Failure {
    fn from(error: metalake::Error) -> Self {
        use metalake::Error as E;
        let (code, kind) = match &error {
            E::Protocol(e) => of_protocol(e.kind()),
            E::NotFound(_) => (StatusCode::NOT_FOUND, "NoSuchTableException"),
            E::Invalid(_) | E::Unsupported(_) | E::Location(_) => (StatusCode::BAD_REQUEST, "BadRequestException"),
            // A condition as its legacy variant answered (the bridge, until this face projects the report): what is not
            // found as `NotFound` was, the rest by its kind.
            E::Condition(report) => {
                let c = report.condition();
                match c.kind() {
                    _ if c.spec().name.ends_with("_NOT_FOUND") => (StatusCode::NOT_FOUND, "NoSuchTableException"),
                    metalake_errors::Kind::Usage => (StatusCode::BAD_REQUEST, "BadRequestException"),
                    metalake_errors::Kind::Conflict => (StatusCode::CONFLICT, "CommitFailedException"),
                    metalake_errors::Kind::Unknown => (StatusCode::GATEWAY_TIMEOUT, "CommitStateUnknownException"),
                    metalake_errors::Kind::Failed => (StatusCode::INTERNAL_SERVER_ERROR, "ServerErrorException"),
                }
            }
            _ => (StatusCode::INTERNAL_SERVER_ERROR, "ServerErrorException"),
        };
        Self::new(code, kind, error.to_string())
    }
}

impl From<Refused> for Failure {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::Invalid(message) => Self::new(StatusCode::BAD_REQUEST, "BadRequestException", message),
            Refused::Conflict(message) => Self::new(StatusCode::CONFLICT, "CommitFailedException", message),
            Refused::ReadOnly(message) => Self::new(StatusCode::FORBIDDEN, "ForbiddenException", message),
        }
    }
}

impl From<ApplyError> for Failure {
    fn from(error: ApplyError) -> Self {
        match error {
            ApplyError::Refused(refused) => refused.into(),
            ApplyError::Core(core) => core.into(),
        }
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let error = json!({"error": {"message": self.message, "type": self.kind, "code": self.code.as_u16()}});
        (self.code, Json(error)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest2_protocol_error_status() {
        for (kind, code) in [
            (ErrorKind::Conflict, 409),
            (ErrorKind::Serialization, 409),
            (ErrorKind::Invalid, 400),
            (ErrorKind::Unsupported, 400),
            (ErrorKind::Permission, 403),
            (ErrorKind::Unknown, 504),
            (ErrorKind::Corrupt, 500),
            (ErrorKind::Postgres, 500),
        ] {
            assert_eq!(of_protocol(kind).0.as_u16(), code, "{kind:?}");
        }
    }

    #[test]
    fn rest2_refused_status_matches_protocol() {
        let conflict = Failure::from(Refused::Conflict("moved".into()));
        assert_eq!((conflict.code, conflict.kind), of_protocol(ErrorKind::Conflict));
        let invalid = Failure::from(Refused::Invalid("no".into()));
        assert_eq!((invalid.code, invalid.kind), of_protocol(ErrorKind::Invalid));
    }

    #[tokio::test]
    async fn error_response_body() {
        let response = Failure::no_namespace("a.b").into_response();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            body,
            json!({"error": {"message": "Namespace does not exist: a.b", "type": "NoSuchNamespaceException", "code": 404}})
        );
    }
}
