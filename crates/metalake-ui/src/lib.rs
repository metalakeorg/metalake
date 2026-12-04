pub mod api;
mod assets;
pub mod browser;
mod frontend;
mod guard;
#[cfg(feature = "lake")]
mod lake;
pub mod notebook;
mod proxy;
#[cfg(test)]
mod tests;
pub mod token;

use std::future::{Future, IntoFuture};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

pub use api::Backend;
use assets::{Dist, Files};
use guard::Access;
pub use notebook::Notebook;
pub use token::Token;

pub const GRACE: Duration = Duration::from_secs(5);

pub fn router(backend: Arc<dyn Backend>, notebook: Arc<Notebook>, token: Token, port: u16) -> Router {
    router_with(Arc::new(Dist), backend, notebook, Access { token, port })
}

pub fn url(address: std::net::SocketAddr, token: &Token) -> String {
    format!("http://{address}/#token={}", token.as_str())
}

pub fn built() -> bool {
    Dist.built()
}

pub async fn serve(
    listener: TcpListener,
    backend: Arc<dyn Backend>,
    notebook: Arc<Notebook>,
    token: Token,
    stop: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let port = listener.local_addr()?.port();
    let served = serve_router(listener, router(backend, notebook.clone(), token, port), stop, GRACE).await;
    notebook.stop().await;
    served
}

pub(crate) async fn serve_router(
    listener: TcpListener,
    router: Router,
    stop: impl Future<Output = ()> + Send + 'static,
    grace: Duration,
) -> std::io::Result<()> {
    let (stopping, stopped) = oneshot::channel::<()>();
    let stop = async move {
        stop.await;
        let _ = stopping.send(());
    };
    let served = axum::serve(listener, router).with_graceful_shutdown(stop).into_future();
    let grace = async {
        if stopped.await.is_ok() {
            tokio::time::sleep(grace).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        served = served => served,
        () = grace => Ok(()),
    }
}

pub(crate) fn router_with(
    files: Arc<dyn Files>,
    backend: Arc<dyn Backend>,
    notebook: Arc<Notebook>,
    access: Access,
) -> Router {
    let access = Arc::new(access);
    Router::new()
        .nest("/api", api::router(backend, notebook.clone()))
        .merge(jupyter_router(notebook))
        .merge(frontend_router(files))
        .layer(axum::middleware::from_fn_with_state(access.clone(), guard::origin))
        .layer(axum::middleware::from_fn_with_state(access.clone(), guard::bearer))
        .layer(axum::middleware::from_fn_with_state(access, guard::host))
        .layer(axum::middleware::from_fn(guard::secured))
}

fn jupyter_router(notebook: Arc<Notebook>) -> Router {
    use axum::routing::any;
    Router::new()
        .route("/jupyter", any(proxy::forward))
        .route("/jupyter/{*rest}", any(proxy::forward))
        .with_state(notebook)
}

pub(crate) fn frontend_router(files: Arc<dyn Files>) -> Router {
    Router::new().fallback(frontend::serve).with_state(files)
}
