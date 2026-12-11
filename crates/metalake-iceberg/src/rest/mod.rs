//! The routes: each takes a request, calls what answers it, and turns the answer or the failure into HTTP. What a client
//! is told lives here, and what it means does not.

mod config;
pub(crate) mod errors;
mod namespaces;
pub(crate) mod prefix;
mod sessions;
mod tables;

use axum::Router;
use axum::routing::{get, post, put};

use crate::state::State;
use errors::Failure;

/// The routes, under no prefix, on `main`, and under a ref's prefix, on that ref ([`prefix`]).
pub(crate) fn router(state: State) -> Router {
    let routes = routes(state.clone());
    Router::new()
        .fallback_service(routes)
        .layer(axum::middleware::from_fn_with_state(state, prefix::route))
}

fn routes(state: State) -> Router {
    Router::new()
        .route("/v1/config", get(config::config))
        .route(sessions::PATH, put(sessions::put))
        .route("/v1/namespaces", get(namespaces::list).post(namespaces::create))
        .route(
            "/v1/namespaces/{namespace}",
            get(namespaces::load).head(namespaces::exists).delete(namespaces::drop),
        )
        .route("/v1/namespaces/{namespace}/properties", post(namespaces::update))
        .route("/v1/tables/rename", post(tables::rename))
        .route("/v1/transactions/commit", post(tables::commit_transaction))
        .route(
            "/v1/namespaces/{namespace}/tables",
            get(tables::list).post(tables::create),
        )
        .route(
            "/v1/namespaces/{namespace}/tables/{table}",
            get(tables::get)
                .head(tables::exists)
                .post(tables::update)
                .delete(tables::drop),
        )
        .route(
            "/v1/namespaces/{namespace}/tables/{table}/credentials",
            get(tables::credentials),
        )
        .fallback(async |uri: axum::http::Uri| Failure::no_route(uri.path()))
        .with_state(state)
}
