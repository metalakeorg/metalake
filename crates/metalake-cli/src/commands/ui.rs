use std::io::ErrorKind;
use std::net::Ipv4Addr;
use std::sync::Arc;

use metalake_client::{Error, Lake};
use metalake_ui::browser::{self, Redirect};
use tokio::net::TcpListener;

use super::signal::stopped;
use crate::args::Ui;

pub async fn run(args: &Ui, lake: Lake) -> Result<(), Error> {
    let listener = listen(args.port, lake.ui_port()).await?;
    let token = metalake_ui::Token::from_environment().map_err(|e| Error::usage(e.to_string()))?;
    let url = metalake_ui::url(listener.local_addr()?, &token);
    if !metalake_ui::built() {
        eprintln!("this metalake was compiled without its UI's frontend: the page says how to build it");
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
    metalake_ui::serve(listener, Arc::new(lake), Arc::new(notebook), token, stopped()).await?;
    Ok(())
}

async fn listen(asked: Option<u16>, preferred: u16) -> Result<TcpListener, Error> {
    if let Some(port) = asked {
        return match TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await {
            Err(e) if e.kind() == ErrorKind::AddrInUse => Err(Error::usage(format!(
                "port {port} is taken: give another, or none for the lake's own"
            ))),
            bound => Ok(bound?),
        };
    }
    // taken or in a Windows reserved range: try another
    match TcpListener::bind((Ipv4Addr::LOCALHOST, preferred)).await {
        Ok(listener) => Ok(listener),
        Err(_) => Ok(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?),
    }
}

fn opened(url: &str) -> Option<Redirect> {
    let redirect = browser::directory().and_then(|dir| Redirect::write(&dir, url));
    match redirect.and_then(|redirect| browser::open(&redirect).map(|()| redirect)) {
        Ok(redirect) => Some(redirect),
        Err(e) => {
            eprintln!("could not open a browser ({e}): open {url}");
            None
        }
    }
}
