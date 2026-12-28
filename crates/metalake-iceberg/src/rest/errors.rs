use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::json;

use metalake_errors::{
    CatalogNotFound, IcebergAccessDenied, IcebergRouteNotFound, NamespaceNotEmpty, NamespaceStateMismatch, RefNotFound,
    SchemaNotFound, TableAlreadyExists, TableNotFound,
};
use metalake_errors_transport::codec::iceberg_rest;
use metalake_errors_transport::report::Report;

use crate::vend::NotMinted;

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

    pub(crate) fn of(condition: impl Into<metalake_errors::Error>) -> Self {
        Self::from(Report::new(condition))
    }

    fn at(self, code: StatusCode) -> Self {
        let kind = match code {
            StatusCode::BAD_REQUEST => "BadRequestException",
            StatusCode::UNAUTHORIZED => "NotAuthorizedException",
            _ => self.kind,
        };
        Self { code, kind, ..self }
    }

    pub(crate) fn is_conflict(&self) -> bool {
        self.code == StatusCode::CONFLICT
    }

    pub(crate) fn unknown_token() -> Self {
        Self::of(IcebergAccessDenied::new().unknown_token()).at(StatusCode::UNAUTHORIZED)
    }

    pub(crate) fn credentials_refused() -> Self {
        Self::of(IcebergAccessDenied::new().credentials_refused())
    }

    pub(crate) fn session_refused() -> Self {
        Self::of(IcebergAccessDenied::new().session_refused())
    }

    pub(crate) fn not_minted(why: NotMinted) -> Self {
        Self::from(why)
    }

    pub(crate) fn no_route(path: &str) -> Self {
        Self::of(IcebergRouteNotFound::new(path))
    }

    pub(crate) fn already_exists(name: &str, on: &str, operation: &str) -> Self {
        Self::of(TableAlreadyExists::new(name).r#ref(on).operation(operation))
    }

    pub(crate) fn no_table(name: &str, on: &str) -> Self {
        Self::of(TableNotFound::new(name).r#ref(on))
    }

    pub(crate) fn namespace_exists(name: &str) -> Self {
        Self::of(NamespaceStateMismatch::new(name, "exists", "absent").already_exists())
    }

    pub(crate) fn namespace_not_empty(name: &str) -> Self {
        Self::of(NamespaceNotEmpty::new(name))
    }

    pub(crate) fn no_namespace(name: &str, on: &str) -> Self {
        Self::of(SchemaNotFound::new(name).r#ref(on))
    }

    pub(crate) fn no_ref(name: &str) -> Self {
        Self::of(RefNotFound::new(name).iceberg_server())
    }

    pub(crate) fn no_session(id: &str, code: StatusCode) -> Self {
        Self::of(RefNotFound::new(format!("session:{id}")).session()).at(code)
    }

    pub(crate) fn no_warehouse(name: &str) -> Self {
        Self::of(RefNotFound::new(name).from("warehouse").iceberg_server()).at(StatusCode::BAD_REQUEST)
    }

    pub(crate) fn no_catalog(catalog: &str, on: &str) -> Self {
        Self::of(CatalogNotFound::new(catalog).r#ref(on)).at(StatusCode::BAD_REQUEST)
    }
}

impl From<Report> for Failure {
    fn from(report: Report) -> Self {
        let (status, _) = iceberg_rest::project(&report);
        let code = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        Self::new(code, iceberg_rest::exception(&report), iceberg_rest::message(&report))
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
    fn rest2_condition_status() {
        use metalake_errors::{
            Cause, IcebergCommitConflict, IcebergRefReadOnly, IcebergRequestInvalid, PostgresConnectionLost,
            PostgresSerializationFailed,
        };
        for (report, code, kind) in [
            (
                Report::new(IcebergCommitConflict::new("moved")),
                409,
                "CommitFailedException",
            ),
            (
                Report::new(PostgresSerializationFailed::new("40001", Cause::foreign("x"))),
                409,
                "CommitFailedException",
            ),
            (
                Report::new(IcebergRequestInvalid::new().malformed()),
                400,
                "BadRequestException",
            ),
            (Report::new(IcebergRefReadOnly::new("v1")), 403, "ForbiddenException"),
            (
                Report::new(PostgresConnectionLost::new(Cause::foreign("x"))),
                503,
                "CommitStateUnknownException",
            ),
        ] {
            let failure = Failure::from(report);
            assert_eq!((failure.code.as_u16(), failure.kind), (code, kind), "{failure:?}");
        }
    }

    #[tokio::test]
    async fn error_response_body() {
        let response = Failure::no_namespace("a.b", "main").into_response();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            body,
            json!({"error": {"message": "Namespace does not exist: a.b", "type": "NoSuchNamespaceException", "code": 404}})
        );
    }
}
