use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;

use crate::token::Token;

#[derive(Debug, Clone)]
pub(crate) struct Access {
    pub token: Token,
    pub port: u16,
}

impl Access {
    fn ui(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn host(&self, given: &str) -> bool {
        let port = self.port;
        [format!("127.0.0.1:{port}"), format!("localhost:{port}")]
            .iter()
            .any(|host| host.eq_ignore_ascii_case(given))
    }

    fn origin(&self, given: &str) -> bool {
        let port = self.port;
        [format!("http://127.0.0.1:{port}"), format!("http://localhost:{port}")]
            .iter()
            .any(|origin| origin.eq_ignore_ascii_case(given))
    }
}

pub(crate) async fn host(State(access): State<Arc<Access>>, request: Request, next: Next) -> Response {
    let given = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok());
    match given {
        Some(given) if access.host(given) => next.run(request).await,
        _ => refuse(
            StatusCode::FORBIDDEN,
            metalake_errors::UiAccessDenied::new(access.ui())
                .host(given.unwrap_or_default())
                .unexpected_host(),
        ),
    }
}

pub(crate) fn under_api(path: &str) -> bool {
    path == "/api" || path.starts_with("/api/")
}

pub(crate) async fn bearer(State(access): State<Arc<Access>>, request: Request, next: Next) -> Response {
    if !under_api(request.uri().path()) || bearer_of(request.headers()).is_some_and(|given| access.token.matches(given))
    {
        return next.run(request).await;
    }
    let mut response = refuse(
        StatusCode::UNAUTHORIZED,
        metalake_errors::UiAccessDenied::new(access.ui()).missing_credential(),
    );
    response
        .headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    response
}

pub(crate) async fn origin(State(access): State<Arc<Access>>, request: Request, next: Next) -> Response {
    let safe =
        !under_api(request.uri().path()) || matches!(*request.method(), Method::GET | Method::HEAD | Method::OPTIONS);
    let own = request
        .headers()
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|given| access.origin(given));
    if safe || own {
        next.run(request).await
    } else {
        refuse(
            StatusCode::FORBIDDEN,
            metalake_errors::UiAccessDenied::new(access.ui()).origin(),
        )
    }
}

pub(crate) fn under_jupyter(path: &str) -> bool {
    path == "/jupyter" || path.starts_with(crate::notebook::PREFIX)
}

pub(crate) async fn secured(request: Request, next: Next) -> Response {
    let jupyter = under_jupyter(request.uri().path());
    let mut response = next.run(request).await;
    if jupyter {
        return response;
    }
    let headers = response.headers_mut();
    for (name, value) in [
        (
            header::CONTENT_SECURITY_POLICY,
            "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
        ),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::REFERRER_POLICY, "no-referrer"),
        (
            header::HeaderName::from_static("cross-origin-opener-policy"),
            "same-origin",
        ),
        (
            header::HeaderName::from_static("cross-origin-resource-policy"),
            "same-origin",
        ),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    response
}

fn bearer_of(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
}

fn refuse(status: StatusCode, condition: impl Into<metalake_errors::Error>) -> Response {
    let report = metalake_errors_transport::report::Report::new(condition);
    let mut response = Response::new(Body::from(metalake_errors_transport::codec::problem::wire(&report)));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/problem+json"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}
