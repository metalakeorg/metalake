use std::io::ErrorKind;
use std::net::Ipv4Addr;
use std::sync::Arc;

use metalake_client::{Error, Lake};
use metalake_errors::UiPortInUse;
use metalake_ui::browser::{self, Redirect};
use tokio::net::TcpListener;

use super::signal::stopped;
use crate::args::Ui;

pub async fn run(args: &Ui, lake: Lake) -> Result<(), Error> {
    let listener = listen(args.port, lake.ui_port()).await?;
    let token = metalake_ui::Token::from_environment()?;
    let url = metalake_ui::url(
        listener.local_addr().map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::UiStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?,
        &token,
    );
    if !metalake_ui::built() {
        metalake_errors_transport::warning::warn("metalake ui", "frontend not built", &[], None);
    }
    println!("{url}");
    let _redirect = if args.no_browser { None } else { opened(&url) };
    eprintln!("serving MetaLake's UI: Ctrl-C stops it");
    let mut notebook = metalake_ui::Notebook::from_environment();
    if let Some(directory) = lake.directory() {
        notebook = notebook
            .keeping(directory.join("notebooks"))
            .on_lake(directory.to_path_buf());
    }
    metalake_ui::serve(listener, Arc::new(lake), Arc::new(notebook), token, stopped())
        .await
        .map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::UiStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?;
    Ok(())
}

async fn listen(asked: Option<u16>, preferred: u16) -> Result<TcpListener, Error> {
    if let Some(port) = asked {
        return match TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await {
            Err(e) if e.kind() == ErrorKind::AddrInUse => Err(Error::new(UiPortInUse::new(
                format!("http://{}:{port}", Ipv4Addr::LOCALHOST),
                i64::from(port),
            ))),
            bound => Ok(bound.map_err(|e| {
                metalake_errors_transport::report::Report::new(metalake_errors::UiStartFailed::new(
                    metalake_errors::Cause::of(e),
                ))
            })?),
        };
    }
    match TcpListener::bind((Ipv4Addr::LOCALHOST, preferred)).await {
        Ok(listener) => Ok(listener),
        Err(_) => Ok(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.map_err(|e| {
            metalake_errors_transport::report::Report::new(metalake_errors::UiStartFailed::new(
                metalake_errors::Cause::of(e),
            ))
        })?),
    }
}

fn opened(url: &str) -> Option<Redirect> {
    let redirect = browser::directory()
        .map_err(|e| e.to_string())
        .and_then(|dir| Redirect::write(&dir, url).map_err(|e| e.to_string()));
    match redirect.and_then(|redirect| browser::open(&redirect).map(|()| redirect).map_err(|e| e.to_string())) {
        Ok(redirect) => Some(redirect),
        Err(e) => {
            metalake_errors_transport::warning::warn(
                "metalake ui",
                "browser not opened",
                &[("url", url.to_string())],
                Some(&e),
            );
            None
        }
    }
}
