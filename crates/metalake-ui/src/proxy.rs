use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode, Uri, header};
use axum::response::Response;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

use metalake_errors::NotebookUnavailable;

use crate::notebook::{Notebook, PREFIX};

pub(crate) async fn forward(State(notebook): State<Arc<Notebook>>, mut request: Request) -> Response {
    let Some((port, _)) = notebook.reach().await else {
        return refused(NotebookUnavailable::new().not_running());
    };
    let bearer = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .get(..7)
                .is_some_and(|scheme| scheme.eq_ignore_ascii_case("bearer "))
        });
    if bearer {
        request.headers_mut().remove(header::AUTHORIZATION);
    }
    let path = request.uri().path_and_query().map_or(PREFIX, |p| p.as_str()).to_owned();
    *request.uri_mut() = Uri::try_from(path).expect("a request's own path");
    let upgrading = request.headers().contains_key(header::UPGRADE);
    let browser = upgrading.then(|| hyper::upgrade::on(&mut request));

    let stream = match TcpStream::connect(("127.0.0.1", port)).await {
        Ok(stream) => stream,
        Err(why) => {
            return refused(
                NotebookUnavailable::new()
                    .cause(metalake_errors::Cause::of(why))
                    .connection_failed(),
            );
        }
    };
    let (mut sender, connection) = match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await {
        Ok(handshake) => handshake,
        Err(why) => {
            return refused(
                NotebookUnavailable::new()
                    .cause(metalake_errors::Cause::of(why))
                    .connection_failed(),
            );
        }
    };
    tokio::spawn(connection.with_upgrades());
    let mut response = match sender.send_request(request).await {
        Ok(response) => response,
        Err(why) => {
            return refused(
                NotebookUnavailable::new()
                    .cause(metalake_errors::Cause::of(why))
                    .no_response(),
            );
        }
    };
    if response.status() == StatusCode::SWITCHING_PROTOCOLS
        && let Some(browser) = browser
    {
        let jupyter = hyper::upgrade::on(&mut response);
        tokio::spawn(async move {
            if let (Ok(browser), Ok(jupyter)) = (browser.await, jupyter.await) {
                let (mut browser, mut jupyter) = (TokioIo::new(browser), TokioIo::new(jupyter));
                let _ = tokio::io::copy_bidirectional(&mut browser, &mut jupyter).await;
            }
        });
    }
    response.map(Body::new)
}

fn refused(condition: NotebookUnavailable) -> Response {
    let report = metalake_errors_transport::report::Report::new(condition);
    let mut response = Response::new(Body::from(metalake_errors_transport::codec::problem::wire(&report)));
    *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/problem+json"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}
